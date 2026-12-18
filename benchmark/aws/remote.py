from os import error
from fabric import Connection, ThreadingGroup as Group
from fabric.exceptions import GroupException
from paramiko import RSAKey
from paramiko.ssh_exception import PasswordRequiredException, SSHException
from os.path import basename, splitext
from time import sleep
from math import ceil
from os.path import join
import subprocess
from concurrent.futures import ThreadPoolExecutor

from benchmark.config import Committee, Key, TSSKey, NodeParameters, BenchParameters, ConfigError
from benchmark.utils import (
    BenchError, Print, PathMaker, progress_bar, client_start, wait_with_crash,
    write_crash_record, region_order_down, down_record, write_down_record,
)
from benchmark.commands import CommandMaker
from benchmark.logs import LogParser, ParseError
from aws.instance import InstanceManager


class FabricError(Exception):
    ''' Wrapper for Fabric exception with a meaningfull error message. '''

    def __init__(self, error):
        assert isinstance(error, GroupException)
        message = list(error.result.values())[-1]
        super().__init__(message)


class ExecutionError(Exception):
    pass


class Bench:
    def __init__(self, ctx):
        self.manager = InstanceManager.make()
        self.settings = self.manager.settings
        try:
            ctx.connect_kwargs.pkey = RSAKey.from_private_key_file(
                self.manager.settings.key_path
            )
            self.connect = ctx.connect_kwargs
        except (IOError, PasswordRequiredException, SSHException) as e:
            raise BenchError('Failed to load SSH key', e)

    def _check_stderr(self, output):
        if isinstance(output, dict):
            for x in output.values():
                if x.stderr:
                    raise ExecutionError(x.stderr)
        else:
            if output.stderr:
                raise ExecutionError(output.stderr)

    def _upload_bundle(self, hosts):
        # The hosts clone and pull from a git bundle of the code instead of a public repo:
        # copy the driver's bundle (repo.url, the same path on the driver and the hosts).
        Print.info(f'Uploading {self.settings.repo_url} to {len(hosts)} hosts...')

        def put(host):
            Connection(host, user='ubuntu', connect_kwargs=self.connect).put(
                self.settings.repo_url, self.settings.repo_url
            )

        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(put, hosts))

    def install(self):
        Print.info('Installing rust and cloning the repo...')
        cmd = [
            'sudo apt-get update',
            'sudo apt-get -y upgrade',
            'sudo apt-get -y autoremove',

            # The following dependencies prevent the error: [error: linker `cc` not found].
            'sudo apt-get -y install build-essential',
            'sudo apt-get -y install cmake',

            # Install rust (non-interactive).
            'curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y',
            'source $HOME/.cargo/env',
            'rustup default stable',

            # This is missing from the Rocksdb installer (needed for Rocksdb).
            'sudo apt-get install -y clang',

            # Clone the repo.
            f'(git clone {self.settings.repo_url} || (cd {self.settings.repo_name} ; git pull))'
        ]
        hosts = self.manager.hosts(flat=True)
        try:
            self._upload_bundle(hosts)
            g = Group(*hosts, user='ubuntu', connect_kwargs=self.connect)
            g.run(' && '.join(cmd), hide=True)
            Print.heading(f'Initialized testbed of {len(hosts)} nodes')
        except (GroupException, ExecutionError) as e:
            e = FabricError(e) if isinstance(e, GroupException) else e
            raise BenchError('Failed to install repo on testbed', e)

    def kill(self, hosts=[], delete_logs=False):
        assert isinstance(hosts, list)
        assert isinstance(delete_logs, bool)
        hosts = hosts if hosts else self.manager.hosts(flat=True)
        delete_logs = CommandMaker.clean_logs() if delete_logs else 'true'
        cmd = [delete_logs, f'({CommandMaker.kill()} || true)']
        try:
            g = Group(*hosts, user='ubuntu', connect_kwargs=self.connect)
            g.run(' && '.join(cmd), hide=True)
        except GroupException as e:
            raise BenchError('Failed to kill nodes', FabricError(e))

    def _select_hosts(self, bench_parameters):
        nodes = max(bench_parameters.nodes)
        
        # Ensure there are enough hosts.
        hosts = self.manager.hosts()
        if sum(len(x) for x in hosts.values()) < nodes:
            return []
    
        # Select the hosts in different data centers: round-robin over the regions in
        # settings order, so host 0 (= node 0) is the first us-east-1 machine.
        ordered = zip(*hosts.values())
        ordered = [x for y in ordered for x in y]
        return ordered[:nodes]

    def _background_run(self, host, command, log_file):
        name = splitext(basename(log_file))[0]
        cmd = f'tmux new -d -s "{name}" "{command} |& tee {log_file}"'
        c = Connection(host, user='ubuntu', connect_kwargs=self.connect)
        output = c.run(cmd, hide=True)
        self._check_stderr(output)

    def _launch_all(self, launches):
        ''' Start every (host, command, log_file) at once, not one ssh after another. '''
        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(lambda launch: self._background_run(*launch), launches))

    def _update(self, hosts):
        Print.info(
            f'Updating {len(hosts)} nodes (branch "{self.settings.branch}")...'
        )
        self._upload_bundle(hosts)
        cmd = [
            f'(cd {self.settings.repo_name} && git fetch -f)',
            f'(cd {self.settings.repo_name} && git checkout -f {self.settings.branch})',
            f'(cd {self.settings.repo_name} && git pull -f)',
            'source $HOME/.cargo/env',
            f'(cd {self.settings.repo_name}/node && {CommandMaker.compile()})',
            CommandMaker.alias_binaries(
                f'./{self.settings.repo_name}/target/release/'
            )
        ]
        g = Group(*hosts, user='ubuntu', connect_kwargs=self.connect)
        g.run(' && '.join(cmd), hide=True)

    def _config(self, hosts, node_parameters):
        Print.info('Generating configuration files...')

        # Cleanup all local configuration files.
        cmd = CommandMaker.cleanup()
        subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)

        # Recompile the latest code.
        cmd = CommandMaker.compile().split()
        subprocess.run(cmd, check=True, cwd=PathMaker.node_crate_path())

        # Create alias for the client and nodes binary.
        cmd = CommandMaker.alias_binaries(PathMaker.binary_path())
        subprocess.run([cmd], shell=True)

        # Generate configuration files.
        keys = []
        key_files = [PathMaker.key_file(i) for i in range(len(hosts))]
        for filename in key_files:
            cmd = CommandMaker.generate_key(filename).split()
            subprocess.run(cmd, check=True)
        # Node 0 = lowest-sorted public key (the fixed leader); it runs on hosts[0],
        # which is the first instance of the first region (us-east-1).
        Key.sort_key_files(key_files)
        keys = [Key.from_file(filename) for filename in key_files]

        # Generate threshold signature files.
        nodes = len(hosts)
        cmd = './node threshold_keys'
        for i in range(nodes):
            cmd += ' --filename ' + PathMaker.threshold_key_file(i)
        cmd = cmd.split()
        subprocess.run(cmd, capture_output=True, check=True)

        names = [x.name for x in keys]
        smvba_addr = [f'{x}:{self.settings.smvba_port}' for x in hosts]
        consensus_addr = [f'{x}:{self.settings.consensus_port}' for x in hosts]
        front_addr = [f'{x}:{self.settings.front_port}' for x in hosts]
        tss_keys = []
        for i in range(nodes):
            tss_keys += [TSSKey.from_file(PathMaker.threshold_key_file(i))]
        ids = [x.id for x in tss_keys]
        mempool_addr = [f'{x}:{self.settings.mempool_port}' for x in hosts]
        committee = Committee(names, ids, consensus_addr,smvba_addr, front_addr, mempool_addr)
        committee.print(PathMaker.committee_file())

        node_parameters.print(PathMaker.parameters_file())

        # Cleanup all nodes.
        cmd = f'{CommandMaker.cleanup()} || true'
        g = Group(*hosts, user='ubuntu', connect_kwargs=self.connect)
        g.run(cmd, hide=True)

        # Upload configuration files.
        progress = progress_bar(hosts, prefix='Uploading config files:')
        for i, host in enumerate(progress):
            c = Connection(host, user='ubuntu', connect_kwargs=self.connect)
            c.put(PathMaker.committee_file(), '.')
            c.put(PathMaker.key_file(i), '.')
            c.put(PathMaker.threshold_key_file(i), '.')
            c.put(PathMaker.parameters_file(), '.')

        return committee

    def _run_single(self, hosts, ids, rate, bench_parameters, node_parameters, debug=False):
        # `ids[k]` is the node id running on `hosts[k]`; down nodes are in neither list.
        Print.info('Booting testbed...')

        # Kill any potentially unfinished run and delete logs.
        self.kill(hosts=hosts, delete_logs=True)

        Print.info('Killed previous instances')
        sleep(10)

        # Run the clients (they will wait for the nodes to be ready).
        # Filter all faulty nodes from the client addresses (or they will wait
        # for the faulty nodes to be online).
        committee = Committee.load(PathMaker.committee_file())
        addresses = [f'{x}:{self.settings.front_port}' for x in hosts]
        rate_share = ceil(rate / committee.size())  # Take faults into account.
        timeout = node_parameters.timeout_delay
        synctime = node_parameters.node_sync_time
        client_logs = [PathMaker.client_log_file(i) for i in ids]
        launches = []
        for host, addr, log_file in zip(hosts, addresses, client_logs):
            cmd = CommandMaker.run_client(
                addr,
                bench_parameters.tx_size,
                rate_share,
                timeout,
                synctime,
                nodes=addresses
            )
            launches.append((host, cmd, log_file))
        self._launch_all(launches)

        Print.info('Clients boosted...')
        sleep(10)

        # Run the nodes.
        key_files = [PathMaker.key_file(i) for i in ids]
        dbs = [PathMaker.db_path(i) for i in ids]
        node_logs = [PathMaker.node_log_file(i) for i in ids]
        threshold_key_files = [PathMaker.threshold_key_file(i) for i in ids]
        launches = []
        for host, key_file, threshold_key_file, db, log_file in zip(hosts, key_files, threshold_key_files, dbs, node_logs):
            cmd = CommandMaker.run_node(
                key_file,
                threshold_key_file,
                PathMaker.committee_file(),
                db,
                PathMaker.parameters_file(),
                debug=debug
            )
            launches.append((host, cmd, log_file))
        self._launch_all(launches)

        # Wait for the nodes to synchronize
        Print.info('Waiting for the nodes to synchronize...')
        sleep(node_parameters.node_sync_time / 1000)

        # Wait for all transactions to be processed.
        duration = bench_parameters.duration
        # Node 0's host; `run` rejects a crash when node 0 is down.
        leader = hosts[ids.index(0)] if bench_parameters.crash_leader_at is not None else None
        self.crash_record = wait_with_crash(
            duration,
            bench_parameters.crash_leader_at,
            lambda: self._crash_leader(leader),
            progress_prefix=f'Running benchmark ({duration} sec):',
            origin_fn=lambda: self._client_start(leader),
        )
        self.kill(hosts=hosts, delete_logs=False)

    def _client_start(self, host):
        # Client 0's logged start on node 0's host (that host's clock): the t_s origin.
        cmd = f"grep -m1 'Start sending transactions' {PathMaker.client_log_file(0)} || true"
        output = Connection(host, user='ubuntu', connect_kwargs=self.connect).run(cmd, hide=True)
        return client_start(output.stdout)

    def _crash_leader(self, host):
        # Node 0 runs on `host` (first instance of us-east-1); kill it and its client.
        cmd = 'tmux kill-session -t node-0 ; tmux kill-session -t client-0 ; ' \
              'pkill -x node ; pkill -x client ; true'
        Connection(host, user='ubuntu', connect_kwargs=self.connect).run(cmd, hide=True)

    def _logs(self, hosts, ids, faults, protocol, ddos, plateau_params=(60, 15, 0),
              metrics_prefix='', down=None):
        # Delete local logs (if any).
        cmd = CommandMaker.clean_logs()
        subprocess.run([cmd], shell=True, stderr=subprocess.DEVNULL)
        if down is not None:
            write_down_record(down, PathMaker.logs_path())

        # Download log files, 16 hosts at a time.
        Print.info(f'Downloading logs from {len(hosts)} hosts...')

        def download(host, i):
            c = Connection(host, user='ubuntu', connect_kwargs=self.connect)
            c.get(PathMaker.node_log_file(i), local=PathMaker.node_log_file(i))
            c.get(
                PathMaker.client_log_file(i), local=PathMaker.client_log_file(i)
            )

        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(download, hosts, ids))

        write_crash_record(
            getattr(self, 'crash_record', None), join(PathMaker.logs_path(), 'crash.json')
        )

        # Parse logs and return the parser.
        Print.info('Parsing logs and computing performance...')
        return LogParser.process(
            PathMaker.logs_path(), faults=faults, protocol=protocol, ddos=ddos,
            plateau_params=plateau_params, metrics_prefix=metrics_prefix
        )

    def run(self, bench_parameters_dict, node_parameters_dict, debug=False):
        assert isinstance(debug, bool)
        Print.heading('Starting remote benchmark')
        try:
            bench_parameters = BenchParameters(bench_parameters_dict)
            node_parameters = NodeParameters(node_parameters_dict)
        except ConfigError as e:
            raise BenchError('Invalid nodes or bench parameters', e)

        # Select which hosts to use.
        selected_hosts = self._select_hosts(bench_parameters)
        if not selected_hosts:
            Print.warn('There are not enough instances available')
            return

        # Update nodes.
        try:
            self._update(selected_hosts)
        except (GroupException, ExecutionError) as e:
            e = FabricError(e) if isinstance(e, GroupException) else e
            raise BenchError('Failed to update nodes', e)

        if node_parameters.protocol == 0:
            Print.info('Running HotStuff')
        elif node_parameters.protocol == 1:
            Print.info('Running Ipotane')
        elif node_parameters.protocol == 2:
            Print.info('Running SMVBA')
        else:
            Print.info('Wrong protocol type!')
            return

        Print.info(f'{bench_parameters.faults} faults')
        Print.info(f'Timeout {node_parameters.timeout_delay} ms, Network delay {node_parameters.network_delay} ms')
        Print.info(f'DDOS attack {node_parameters.ddos}')

        hosts_by_region = self.manager.hosts()
        hosts = selected_hosts[:bench_parameters.nodes[0]]
        # Upload all configuration files.
        try:
            self._config(hosts, node_parameters)
        except (subprocess.SubprocessError, GroupException) as e:
            e = FabricError(e) if isinstance(e, GroupException) else e
            Print.error(BenchError('Failed to configure nodes', e))
        
        # Run benchmarks.
        for n in bench_parameters.nodes:
            for r in bench_parameters.rate:
                Print.heading(f'\nRunning {n} nodes (input rate: {r:,} tx/s)')
                hosts = selected_hosts[:n]

                # Upload all configuration files.
                # try:
                #     self._config(hosts, node_parameters)
                # except (subprocess.SubprocessError, GroupException) as e:
                #     e = FabricError(e) if isinstance(e, GroupException) else e
                #     Print.error(BenchError('Failed to configure nodes', e))
                #     continue

                # Do not boot faulty nodes: crash in region order, keeping node ids.
                faults = bench_parameters.faults
                down_ids = region_order_down(
                    hosts, hosts_by_region, self.settings.aws_regions, n, faults
                )
                if bench_parameters.crash_leader_at is not None and 0 in down_ids:
                    raise BenchError(
                        'Cannot crash the leader',
                        ExecutionError(f'node 0 is already down (down ids {down_ids})')
                    )
                ids = [i for i in range(n) if i not in down_ids]
                down = down_record(hosts, hosts_by_region, down_ids, n, faults)
                hosts = [hosts[i] for i in ids]
                Print.info(f'Down nodes (region order): {down_ids}')

                protocol = node_parameters.protocol
                ddos = node_parameters.ddos

                # Run the benchmark.
                for i in range(bench_parameters.runs):
                    Print.heading(f'Run {i+1}/{bench_parameters.runs}')
                    try:
                        self._run_single(
                            hosts, ids, r, bench_parameters, node_parameters, debug
                        )
                        prefix = f'{n}-{r}-{bench_parameters.tx_size}-{faults}-'
                        self._logs(
                            hosts, ids, faults, protocol, ddos,
                            bench_parameters.plateau_params, prefix, down
                        ).print(
                            PathMaker.result_file(n, r, bench_parameters.tx_size, faults),
                            PathMaker.txs_file(n, r, bench_parameters.tx_size, faults),
                            PathMaker.latency_file(n,r,bench_parameters.tx_size,faults)
                        )
                        write_down_record(down, PathMaker.results_path(), prefix=prefix)
                    except (subprocess.SubprocessError, GroupException, ParseError) as e:
                        self.kill(hosts=hosts)
                        if isinstance(e, GroupException):
                            e = FabricError(e)
                        Print.error(BenchError('Benchmark failed', e))
                        continue
