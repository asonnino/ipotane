from csv import writer
from datetime import datetime
from json import dump, load
from math import ceil, floor
from glob import glob
from multiprocessing import Pool
from os.path import dirname, join
from re import findall, search
from statistics import mean

from benchmark.utils import Print


class ParseError(Exception):
    pass


class LogParser:
    def __init__(self, clients, nodes, faults, protocol, ddos,
                 plateau_params=(60, 15, 0), metrics_prefix='', crash=None):
        inputs = [clients, nodes]
        assert all(isinstance(x, list) for x in inputs)
        assert all(isinstance(x, str) for y in inputs for x in y)
        assert all(x for x in inputs)

        self.protocol = protocol
        self.plateau_params = plateau_params
        self.metrics_prefix = metrics_prefix
        self.crash = crash
        self.ddos = ddos
        self.faults = faults
        self.committee_size = len(nodes) + faults

        # Parse the clients logs.
        try:
            with Pool() as p:
                results = p.map(self._parse_clients, clients)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse client logs: {e}')
        self.size, self.rate, self.start, misses, self.sent_samples \
            = zip(*results)
        self.misses = sum(misses)

        # Parse the nodes logs.
        try:
            with Pool() as p:
                results = p.map(self._parse_nodes, nodes)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse node logs: {e}')
        proposals, commits, sizes, self.received_samples, timeouts, self.configs,h_proposals,h_commits,d2t_samples \
            = zip(*results)
        self.proposals = self._merge_results([x.items() for x in proposals])
        self.commits = self._merge_results([x.items() for x in commits])
        self.h_proposals = self._merge_results([x.items() for x in h_proposals])
        self.h_commits = self._merge_results([x.items() for x in h_commits])
        sizes = self._merge_results([x.items() for x in sizes])
        self.d2t_samples = self._merge_results([x.items() for x in d2t_samples])
        self.sizes = {
            k[:44]: sizes[k[:44]] for k,_ in self.h_commits.items() if k[:44] in sizes
        }

        self.timeouts = max(timeouts)

        # Check whether clients missed their target rate.
        if self.misses != 0:
            Print.warn(
                f'Clients missed their target rate {self.misses:,} time(s)'
            )

        # Check whether the nodes timed out.
        # Note that nodes are expected to time out once at the beginning.
        if self.timeouts > 1:
            Print.warn(f'Nodes timed out {self.timeouts:,} time(s)')

    def _merge_results(self, input):
        # Keep the earliest timestamp.
        merged = {}
        for x in input:
            for k, v in x:
                if not k in merged or merged[k] > v:
                    merged[k] = v
        return merged

    def _parse_clients(self, log):
        if search(r'Error', log) is not None:
            raise ParseError('Client(s) panicked')

        size = int(search(r'Transactions size: (\d+)', log).group(1))
        rate = int(search(r'Transactions rate: (\d+)', log).group(1))

        tmp = search(r'\[(.*Z) .* Start ', log).group(1)
        start = self._to_posix(tmp)

        misses = len(findall(r'rate too high', log))

        tmp = findall(r'\[(.*Z) .* sample transaction (\d+)', log)
        samples = {int(s): self._to_posix(t) for t, s in tmp}

        return size, rate, start, misses, samples

    def _parse_nodes(self, log):
        if search(r'panic', log) is not None:
            raise ParseError('Client(s) panicked')

        tmp_p = findall(r'\[(.*Z) .* Created B(\d+)\(([^ ]+)\) epoch (\d+) round (\d+) tag (\d+)', log)
        tmp = [(d, self._to_posix(t)) for t, _, d, _, _, _ in tmp_p]
        proposals = self._merge_results([tmp])

        tmp = [(d+e+"="+h+"="+g+"="+r,self._to_posix(t)) for t, h, d, e, r, g in tmp_p]
        h_proposals = self._merge_results([tmp])

        tmp_c = findall(r'\[(.*Z) .* Committed B(\d+)\(([^ ]+)\) epoch (\d+) round (\d+) tag (\d+)', log)
        tmp = [(d, self._to_posix(t)) for t, _, d, _, _, _ in tmp_c]
        commits = self._merge_results([tmp])

        tmp = [(d+e+"="+h+"="+g+"="+r,self._to_posix(t)) for t, h, d, e, r, g in tmp_c]
        h_commits = self._merge_results([tmp])

        tmp = findall(r'Payload ([^ ]+) contains (\d+) B', log)
        sizes = {d: int(s) for d, s in tmp}

        tmp = findall(r'\[(.*Z) .* Payload ([^ ]+) contains sample tx (\d+)', log)
        samples = {int(s): d for _,d, s in tmp}
        d2t_samples= {d:self._to_posix(t) for t,d,_ in tmp}

        tmp = findall(r'.* WARN .* Timeout', log)
        timeouts = len(tmp)

        configs = {
            'consensus': {
                'timeout_delay': int(
                    search(r'Consensus timeout delay .* (\d+)', log).group(1)
                ),
                'sync_retry_delay': int(
                    search(
                        r'Consensus synchronizer retry delay .* (\d+)', log
                    ).group(1)
                ),
                'max_payload_size': int(
                    search(r'Consensus max payload size .* (\d+)', log).group(1)
                ),
                'min_block_delay': int(
                    search(r'Consensus min block delay .* (\d+)', log).group(1)
                ),
            },
            'mempool': {
                'queue_capacity': int(
                    search(r'Mempool queue capacity set to (\d+)', log).group(1)
                ),
                # 'sync_retry_delay': int(
                #     search(
                #         r'Mempool synchronizer retry delay .* (\d+)', log
                #     ).group(1)
                # ),
                'max_payload_size': int(
                    search(r'Mempool max payload size .* (\d+)', log).group(1)
                ),
                'min_block_delay': int(
                    search(r'Mempool min block delay .* (\d+)', log).group(1)
                ),
            }
        }

        return proposals, commits, sizes, samples, timeouts, configs,h_proposals,h_commits,d2t_samples

    def _to_posix(self, string):
        x = datetime.fromisoformat(string.replace('Z', '+00:00'))
        return datetime.timestamp(x)

    def _consensus_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.proposals.values()), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _consensus_latency(self):
        latency = [c - self.h_proposals[d] for d, c in self.h_commits.items()]
        return mean(latency) if latency else 0

    def _end_to_end_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.start), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _end_to_end_latency(self):
        latency = []
        for sent, received in zip(self.sent_samples, self.received_samples):
            for tx_id, batch_id in received.items():
                if batch_id in self.commits:
                    assert tx_id in sent  # We receive txs that we sent.
                    start = sent[tx_id]
                    end = self.commits[batch_id]
                    latency += [end-start]
        # for d,t in self.commits.items():
        #     if d in self.d2t_samples:
        #         start = self.d2t_samples[d]
        #         end = t
        #         latency += [end-start]
        return mean(latency) if latency else 0

    def result(self):
        consensus_latency = self._consensus_latency() * 1000
        consensus_tps, consensus_bps, _ = self._consensus_throughput()
        end_to_end_tps, end_to_end_bps, duration = self._end_to_end_throughput()
        end_to_end_latency = self._end_to_end_latency() * 1000

        consensus_timeout_delay = self.configs[0]['consensus']['timeout_delay']
        consensus_sync_retry_delay = self.configs[0]['consensus']['sync_retry_delay']
        consensus_max_payload_size = self.configs[0]['consensus']['max_payload_size']
        consensus_min_block_delay = self.configs[0]['consensus']['min_block_delay']
        mempool_queue_capacity = self.configs[0]['mempool']['queue_capacity']
        # mempool_sync_retry_delay = self.configs[0]['mempool']['sync_retry_delay']
        mempool_max_payload_size = self.configs[0]['mempool']['max_payload_size']
        mempool_min_block_delay = self.configs[0]['mempool']['min_block_delay']

        return (
            '\n'
            '-----------------------------------------\n'
            ' SUMMARY:\n'
            '-----------------------------------------\n'
            ' + CONFIG:\n'
            f' Protocol: {self.protocol} \n'
            f' DDOS attack: {self.ddos} \n'
            f' Committee size: {self.committee_size} nodes\n'
            f' Input rate: {sum(self.rate):,} tx/s\n'
            f' Transaction size: {self.size[0]:,} B\n'
            f' Faults: {self.faults} nodes\n'
            f' Execution time: {round(duration):,} s\n'
            '\n'
            f' Consensus timeout delay: {consensus_timeout_delay:,} ms\n'
            f' Consensus sync retry delay: {consensus_sync_retry_delay:,} ms\n'
            f' Consensus max payloads size: {consensus_max_payload_size:,} B\n'
            f' Consensus min block delay: {consensus_min_block_delay:,} ms\n'
            f' Mempool queue capacity: {mempool_queue_capacity:,} B\n'
            # f' Mempool sync retry delay: {mempool_sync_retry_delay:,} ms\n'
            f' Mempool max payloads size: {mempool_max_payload_size:,} B\n'
            f' Mempool min block delay: {mempool_min_block_delay:,} ms\n'
            '\n'
            ' + RESULTS:\n'
            f' Consensus TPS: {round(consensus_tps):,} tx/s\n'
            f' Consensus BPS: {round(consensus_bps):,} B/s\n'
            f' Consensus latency: {round(consensus_latency):,} ms\n'
            '\n'
            f' End-to-end TPS: {round(end_to_end_tps):,} tx/s\n'
            f' End-to-end BPS: {round(end_to_end_bps):,} B/s\n'
            f' End-to-end latency: {round(end_to_end_latency):,} ms\n'
            '-----------------------------------------\n'
        )
    
    def latencyWithTime(self):
        t2d,c_times = {},[]#time to digest
        for d,t in self.commits.items():
            if t not in t2d:
                t2d[t]=[]
                c_times+=[t]
            t2d[t].append(d)
            

        c_times.sort() # 按提交时间排序
        latencyWTime = []

        for t in c_times:
            txs = t2d[t]
            p_times = [] # 记录create时间
            ct2d = {}
            for d in txs:
                pt = self.proposals[d]
                if pt not in ct2d:
                    ct2d[pt]=[]
                    p_times.append(pt)
                ct2d[pt].append(d)
                
            p_times.sort() # 内部按created 时间排序

            for pt in p_times:
                ptxs = ct2d[pt]
                for d in ptxs:
                    if d in self.d2t_samples:
                        start = self.d2t_samples[d]
                        end = self.commits[d]
                        latencyWTime.append((d,end-start+1.3))
        content ,seq= "",0
        for d,t in latencyWTime:
            num = self.sizes[d]/self.size[0]
            content += f'{seq},{t},{num}\n'
            seq+=1

        return content+"\n"

        

    def transactionsWithTime(self):
        times,t_times = [],[0]
        time2num = {}
        for k,t in self.commits.items():
            if k in self.sizes:
                if t not in time2num:
                    time2num[t] = 0
                    times.append(t)
                time2num[t] += self.sizes[k]/self.size[0]

        times.sort()
        start = min(self.proposals.values())    
        times.insert(0,start)
        time2num[start] = 0

        key,temp = 0.0 ,{}
        for t in times:
            d = t-start
            if d<=0.002:
                d=0
            key+=d
            start+=d
            if len(t_times)==0 or t_times[-1]!=key:
                t_times.append(key)    
            temp[key] = temp.get(key-d,0) + time2num[t]

        content = ""
        for i,t in enumerate(t_times):
            line = ""
            if i!=0:
                line += f'{t},{temp[t_times[i-1]]}\n'
            line += f'{t},{temp[t]}\n'
            content+=line
        content += "\n"
        return content

    def sample_commits(self):
        '''Per sample tx: (sample_id, sent_s, committed_s), times since the
        earliest client start. Same log lines as `_end_to_end_latency`: client
        send time -> earliest commit time of the batch holding the sample.'''
        t0 = min(self.start)
        rows = []
        for client, (sent, received) in enumerate(
            zip(self.sent_samples, self.received_samples)
        ):
            for tx_id, batch_id in received.items():
                if batch_id in self.commits and tx_id in sent:
                    rows.append((
                        f'{client}-{tx_id}',
                        sent[tx_id] - t0,
                        self.commits[batch_id] - t0,
                    ))
        rows.sort(key=lambda r: r[2])
        return rows

    def _commit_tx_counts(self):
        '''(commit time since t0, tx count) per committed batch; the tx count
        is batch bytes / tx size, as in the end-to-end throughput.'''
        t0 = min(self.start)
        return [
            (t - t0, self.sizes[d] / self.size[0])
            for d, t in self.commits.items() if d in self.sizes
        ]

    @staticmethod
    def _percentile(values, q):
        # Nearest-rank percentile.
        values = sorted(values)
        return values[max(0, ceil(q * len(values)) - 1)]

    def timeseries(self, step=2):
        rows = self.sample_commits()
        txs = self._commit_tx_counts()
        end = max([c for _, _, c in rows] + [t for t, _ in txs] + [0])
        series = []
        for k in range(int(floor(end / step)) + 1):
            lo, hi = k * step, (k + 1) * step
            n = sum(c for t, c in txs if lo <= t < hi)
            lats = [(c - s) * 1000 for _, s, c in rows if lo <= c < hi]
            series.append((
                lo, n / step,
                self._percentile(lats, 0.5) if lats else None,
                self._percentile(lats, 0.9) if lats else None,
                len(lats),
            ))
        return series

    def plateau(self, window=60, step=15, warmup=0):
        '''Windows (t-window, t] at every multiple of `step`; t >= window +
        warmup. Drop tps > 1.1 x offered load, then keep tps >= 0.9 x max; mean tps, min p50, min p90.'''
        rows = self.sample_commits()
        txs = self._commit_tx_counts()
        end = max([c for _, _, c in rows] + [t for t, _ in txs] + [0])
        samples = []
        t = step * ceil((window + warmup) / step)
        while t <= end:
            n = sum(c for x, c in txs if t - window < x <= t)
            lats = [(c - s) * 1000 for _, s, c in rows if t - window < c <= t]
            if lats:
                samples.append((
                    t, n / window,
                    self._percentile(lats, 0.5), self._percentile(lats, 0.9),
                ))
            t += step
        if not samples:
            return {
                'tps': None, 'e2e_p50_ms': None, 'e2e_p90_ms': None,
                'window_s': window, 'step_s': step, 'warmup_s': warmup,
                'samples': 0, 'kept': 0,
            }
        offered = sum(self.rate) if self.rate else None
        offered = offered if offered and offered > 0 else None
        # Drop catch-up bursts (tps > 1.1 x offered load) before taking the max.
        pool = samples if offered is None else [x for x in samples if x[1] <= 1.1 * offered]
        if not pool:
            return {
                'tps': None, 'e2e_p50_ms': None, 'e2e_p90_ms': None,
                'window_s': window, 'step_s': step, 'warmup_s': warmup,
                'samples': len(samples), 'kept': 0,
                'offered_tps': offered, 'burst_cap': 1.1,
            }
        peak = max(x[1] for x in pool)
        kept = [x for x in pool if x[1] >= 0.9 * peak]
        return {
            'offered_tps': offered, 'burst_cap': 1.1,
            'tps': mean(x[1] for x in kept),
            'e2e_p50_ms': min(x[2] for x in kept),
            'e2e_p90_ms': min(x[3] for x in kept),
            'window_s': window, 'step_s': step, 'warmup_s': warmup,
            'samples': len(samples), 'kept': len(kept),
            'kept_t_s': [x[0] for x in kept],
        }

    def write_metrics(self, result_filename, prefix=''):
        folder = dirname(result_filename)
        window, step, warmup = self.plateau_params
        with open(join(folder, f'{prefix}timeseries.csv'), 'w', newline='') as f:
            out = writer(f)
            out.writerow(['t_s', 'tps', 'p50_ms', 'p90_ms', 'committed_samples'])
            for t, tps, p50, p90, n in self.timeseries():
                out.writerow([
                    t, round(tps, 1),
                    '' if p50 is None else round(p50, 3),
                    '' if p90 is None else round(p90, 3), n,
                ])
        plateau = self.plateau(window, step, warmup)
        if self.crash is not None:
            plateau['crash_leader_at'] = self.crash['crash_leader_at']
            plateau['crash_kill_time_utc'] = self.crash['kill_time_utc']
            plateau['crash_t_s'] = self.crash['kill_time_posix'] - min(self.start)
        with open(join(folder, f'{prefix}plateau.json'), 'w') as f:
            dump(plateau, f, indent=2)
        with open(join(folder, f'{prefix}commits.csv'), 'w', newline='') as f:
            out = writer(f)
            out.writerow(['sample_id', 'sent_s', 'committed_s', 'latency_ms'])
            for sample_id, sent, committed in self.sample_commits():
                out.writerow([
                    sample_id, round(sent, 6), round(committed, 6),
                    round((committed - sent) * 1000, 3),
                ])

    def print(self, r_filename,t_filename,l_filename):
        assert isinstance(r_filename, str)
        assert isinstance(t_filename, str)
        with open(r_filename, 'a') as f:
            f.write(self.result())
        with open(t_filename, 'a') as f:
            f.write(self.transactionsWithTime())
        with open(l_filename, 'a') as f:
            f.write(self.latencyWithTime())
        self.write_metrics(r_filename, self.metrics_prefix)

    @classmethod
    def process(cls, directory, faults=0, protocol=0, ddos=False,
                plateau_params=(60, 15, 0), metrics_prefix=''):
        assert isinstance(directory, str)

        clients = []
        for filename in sorted(glob(join(directory, 'client-*.log'))):
            with open(filename, 'r') as f:
                clients += [f.read()]
        nodes = []
        for filename in sorted(glob(join(directory, 'node-*.log'))):
            with open(filename, 'r') as f:
                nodes += [f.read()]

        crash = None
        try:
            with open(join(directory, 'crash.json'), 'r') as f:
                crash = load(f)
        except OSError:
            pass

        return cls(clients, nodes, faults=faults, protocol=protocol, ddos=ddos,
                   plateau_params=plateau_params, metrics_prefix=metrics_prefix,
                   crash=crash)
