import concurrent.futures
import statistics
import sys
import time
from test_library import LibraryTestClient


def search(_):
    started = time.perf_counter()
    try:
        result = LibraryTestClient().send_request('SearchBook', {'query': 'Толстой'})
        return time.perf_counter() - started, bool(result.get('success'))
    except Exception:
        return time.perf_counter() - started, False


def borrow(copy_id):
    try:
        return LibraryTestClient().send_request('BorrowBook', {'copyId': copy_id, 'readerId': 1}).get('success', False)
    except Exception:
        return False


if __name__ == '__main__':
    if len(sys.argv) != 2:
        raise SystemExit('Укажите ID свободного тестового экземпляра книги')
    start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(search, range(100)))
    elapsed = time.perf_counter() - start
    durations = sorted(item[0] for item in results)
    print(f'Запросов/с: {100 / elapsed:.2f}; p95: {durations[94] * 1000:.1f} мс; ошибок: {sum(not ok for _, ok in results)}')
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        successes = sum(pool.map(borrow, [int(sys.argv[1])] * 10))
    print(f'Успешных выдач: {successes} из 10')
    if successes != 1 or not all(ok for _, ok in results):
        raise SystemExit(1)
