from fabric import task

from benchmark.local import LocalBench
from benchmark.logs import ParseError, LogParser
from benchmark.utils import Print, PathMaker, BenchError
from benchmark.plot import Ploter, PlotError
from aws.instance import InstanceManager
from aws.remote import Bench, BenchError


@task
def local(ctx):
    ''' Run benchmarks on localhost '''
    bench_params = {
        'nodes': 4,
        'rate': 10_000,
        'tx_size': 512,
        'faults': 0,
        'duration': 30,
        'crash_leader_at': None, # seconds into the run: kill node 0 and its client
    }
    node_params = {
        'consensus': {
            'node_sync_time': 500,
            'timeout_delay': 1_000,
            'sync_retry_delay': 10_000,
            'max_payload_size': 1_000,
            'min_block_delay': 0,
            'network_delay': 10_000, # message delay on the leaders' proposals during DDoS
            'ddos': True, # True for DDoS attack on the leader, False otherwise
            'random_ddos': False,
            'random_ddos_chance': 10,
            'fallback_length': 2,
            'exp': 0, # multiplicative factor for exponential fallback
            'fixed_leader': False, # True: node 0 (lowest-sorted key) leads every sync-path view
        },
        'mempool': {
            'queue_capacity': 100_000,
            'sync_retry_delay': 10_000,
            'max_payload_size': 500_000,
            'min_block_delay': 0
        },
        'protocol': 1, # 0 for 2-chain HotStuff, 1 for ParBFT, 2 for SMVBA
    }
    try:
        parser = LocalBench(bench_params, node_params).run(debug=False)
        print(parser.result())
        # Also writes timeseries.csv, plateau.json and commits.csv in ./results.
        parser.print(
            PathMaker.result_file(
                bench_params['nodes'], bench_params['rate'],
                bench_params['tx_size'], bench_params['faults']
            ),
            PathMaker.txs_file(
                bench_params['nodes'], bench_params['rate'],
                bench_params['tx_size'], bench_params['faults']
            ),
            PathMaker.latency_file(
                bench_params['nodes'], bench_params['rate'],
                bench_params['tx_size'], bench_params['faults']
            ),
        )
    except BenchError as e:
        Print.error(e)


@task
def create(ctx, nodes=16):
    ''' Create a testbed: `nodes` instances spread over the regions of settings.json
    (extra ones go to the first regions), or an explicit comma-separated per-region
    list such as "3,3,3,3,2,2". Hosts are later assigned to nodes in region order, so
    node 0 is in the first region (us-east-1). '''
    try:
        regions = len(InstanceManager.make().settings.aws_regions)
        if isinstance(nodes, str) and ',' in nodes:
            counts = [int(x) for x in nodes.split(',')]
        else:
            total = int(nodes)
            counts = [total // regions + (1 if i < total % regions else 0)
                      for i in range(regions)]
        if len(counts) != regions or counts[0] < 1:
            raise BenchError(
                'Need one count per region and at least one instance in the first region',
                ValueError(str(counts)))
        InstanceManager.make().create_instances(counts)
    except BenchError as e:
        Print.error(e)


@task
def destroy(ctx):
    ''' Destroy the testbed '''
    try:
        InstanceManager.make().terminate_instances()
    except BenchError as e:
        Print.error(e)


@task
def start(ctx, max=10):
    ''' Start at most `max` machines per data center '''
    try:
        InstanceManager.make().start_instances(max)
    except BenchError as e:
        Print.error(e)


@task
def stop(ctx):
    ''' Stop all machines '''
    try:
        InstanceManager.make().stop_instances()
    except BenchError as e:
        Print.error(e)


@task
def info(ctx):
    ''' Display connect information about all the available machines '''
    try:
        InstanceManager.make().print_info()
    except BenchError as e:
        Print.error(e)


@task
def install(ctx):
    ''' Install ParBFT1 on all machines '''
    try:
        Bench(ctx).install()
    except BenchError as e:
        Print.error(e)


@task
def remote(ctx):
    ''' Run benchmarks on AWS '''
    bench_params = {
        'nodes': [16],
        'rate': [80_000,70_000,60_000,50_000],
        'tx_size': 512,
        'faults': 0, 
        'duration': 200,
        'runs': 1,
        'crash_leader_at': None, # seconds into the run: kill node 0 and its client (no recovery)
    }
    node_params = {
        'consensus': {
            'node_sync_time': 60_000,
            'timeout_delay': 5_000,
            'sync_retry_delay': 100_000,
            'max_payload_size': 1_000,
            'min_block_delay': 100, 
            'network_delay': 20_000, # message delay on the leaders' proposals during DDoS
            'ddos': False, # True for DDoS attack on the leader, False otherwise
            'random_ddos': False,
            'random_ddos_chance': 20,
            'fallback_length': 2,
            'exp': 1, # multiplicative factor for exponential fallback
            'fixed_leader': False, # True: node 0 (lowest-sorted key) leads every sync-path view
        },
        'mempool': {
            'queue_capacity': 100_000,
            'sync_retry_delay': 100_000,
            'max_payload_size': 500_000,
            'min_block_delay': 100
        },
        'protocol': 1, # 0 for 2-chain HotStuff, 1 for Ditto, 2 for 2-chain VABA
    }
    try:
        Bench(ctx).run(bench_params, node_params, debug=False)
    except BenchError as e:
        Print.error(e)


@task
def plot(ctx):
    ''' Plot performance using the logs generated by "fab remote" '''
    plot_params = {
        'nodes': [10, 20, 50],
        'tx_size': 512,
        'faults': [0],
        'max_latency': [3_000, 6_000]
    }
    try:
        Ploter.plot(plot_params)
    except PlotError as e:
        Print.error(BenchError('Failed to plot performance', e))


@task
def kill(ctx):
    ''' Stop any ParBFT execution on all machines '''
    try:
        Bench(ctx).kill()
    except BenchError as e:
        Print.error(e)


@task
def logs(ctx):
    ''' Print a summary of the logs '''
    try:
        LogParser.process('./logs').print("./results/temp_result.txt","./results/temp_txs.txt","./results/temp_latency.txt")
    except ParseError as e:
        Print.error(BenchError('Failed to parse logs', e))
