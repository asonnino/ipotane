from datetime import datetime, timezone
from json import dump
from os.path import join
from time import sleep, time


class BenchError(Exception):
    def __init__(self, message, error):
        assert isinstance(error, Exception)
        self.message = message
        self.cause = error
        super().__init__(message)


class PathMaker:
    @staticmethod
    def binary_path():
        return join('..', 'target', 'release')

    @staticmethod
    def node_crate_path():
        return join('..', 'node')

    @staticmethod
    def committee_file():
        return '.committee.json'

    @staticmethod
    def parameters_file():
        return '.parameters.json'

    @staticmethod
    def key_file(i):
        assert isinstance(i, int) and i >= 0
        return f'.node-{i}.json'

    @staticmethod
    def threshold_key_file(i):
        assert isinstance(i, int) and i >= 0
        return f'.node-tss-{i}.json'
        
    @staticmethod
    def db_path(i):
        assert isinstance(i, int) and i >= 0
        return f'.db-{i}'

    @staticmethod
    def logs_path():
        return 'logs'

    @staticmethod
    def node_log_file(i):
        assert isinstance(i, int) and i >= 0
        return join(PathMaker.logs_path(), f'node-{i}.log')

    @staticmethod
    def client_log_file(i):
        assert isinstance(i, int) and i >= 0
        return join(PathMaker.logs_path(), f'client-{i}.log')

    @staticmethod
    def results_path():
        return 'results'

    @staticmethod
    def result_file(nodes, rate, tx_size, faults):
        return join(
            PathMaker.results_path(), f'bench-{nodes}-{rate}-{tx_size}-{faults}.txt'
        )

    @staticmethod
    def txs_file(nodes, rate, tx_size, faults):
        return join(
            PathMaker.results_path(), f'txs-{nodes}-{rate}-{tx_size}-{faults}.txt'
        )
    
    @staticmethod
    def latency_file(nodes,rate,tx_size,faults):
        return join(
            PathMaker.results_path(), f'latency-{nodes}-{rate}-{tx_size}-{faults}.txt'
        )
    @staticmethod
    def plots_path():
        return 'plots'

    @staticmethod
    def agg_file(type, nodes, rate, tx_size, faults, max_latency):
        return join(
            PathMaker.plots_path(),
            f'{type}-{nodes}-{rate}-{tx_size}-{faults}-{max_latency}.txt'
        )

    @staticmethod
    def plot_file(name, ext):
        return join(PathMaker.plots_path(), f'{name}.{ext}')


class Color:
    HEADER = '\033[95m'
    OK_BLUE = '\033[94m'
    OK_GREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    END = '\033[0m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'


class Print:
    @staticmethod
    def heading(message):
        assert isinstance(message, str)
        print(f'{Color.OK_GREEN}{message}{Color.END}')

    @staticmethod
    def info(message):
        assert isinstance(message, str)
        print(message)

    @staticmethod
    def warn(message):
        assert isinstance(message, str)
        print(f'{Color.BOLD}{Color.WARNING}WARN{Color.END}: {message}')

    @staticmethod
    def error(e):
        assert isinstance(e, BenchError)
        print(f'\n{Color.BOLD}{Color.FAIL}ERROR{Color.END}: {e}\n')
        causes, current_cause = [], e.cause
        while isinstance(current_cause, BenchError):
            causes += [f'  {len(causes)}: {e.cause}\n']
            current_cause = current_cause.cause
        causes += [f'  {len(causes)}: {type(current_cause)}\n']
        causes += [f'  {len(causes)}: {current_cause}\n']
        print(f'Caused by: \n{"".join(causes)}\n')


def progress_bar(iterable, prefix='', suffix='', decimals=1, length=30, fill='█', print_end='\r'):
    total = len(iterable)

    def printProgressBar(iteration):
        formatter = '{0:.'+str(decimals)+'f}'
        percent = formatter.format(100 * (iteration / float(total)))
        filledLength = int(length * iteration // total)
        bar = fill * filledLength + '-' * (length - filledLength)
        print(f'\r{prefix} |{bar}| {percent}% {suffix}', end=print_end)

    printProgressBar(0)
    for i, item in enumerate(iterable):
        yield item
        printProgressBar(i + 1)
    print()


def wait_with_crash(duration, crash_at, crash_fn, progress_prefix=None):
    '''Sleep `duration` seconds; if `crash_at` is set, call `crash_fn` once, `crash_at`
    seconds after entry (no recovery). Returns {'crash_leader_at', 'kill_time_utc',
    'kill_time_posix'} for the kill, or None. The kill time is taken just before the
    kill commands are issued.'''
    start = time()
    ticks = [duration * (i + 1) / 100 for i in range(100)]
    if crash_at is not None:
        ticks = sorted(ticks + [float(crash_at)])
    ticks = ticks if progress_prefix is None else progress_bar(ticks, prefix=progress_prefix)
    record = None
    for tick in ticks:
        remaining = start + tick - time()
        if remaining > 0:
            sleep(remaining)
        if crash_at is not None and record is None and time() - start >= crash_at:
            now = time()
            record = {
                'crash_leader_at': crash_at,
                'kill_time_posix': now,
                'kill_time_utc': datetime.fromtimestamp(now, timezone.utc).isoformat(),
            }
            Print.info(f'Crashing node 0 and its client at {record["kill_time_utc"]}')
            crash_fn()
    return record


def write_crash_record(record, path):
    if record is not None:
        with open(path, 'w') as f:
            dump(record, f, indent=2)
