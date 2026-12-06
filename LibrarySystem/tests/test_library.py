import socket
import json
import struct
import threading
import time
import pytest
import os

class LibraryTestClient:
    """Клиент для отправки запросов на C# сервер по протоколу TCP + JSON"""
    
    def __init__(self, host='127.0.0.1', port=None):
        self.host = host
        self.port = port if port is not None else int(os.environ.get('LIBRARY_TEST_PORT', '5000'))

    def send_request(self, operation, parameters=None):
        if parameters is None:
            parameters = {}

        request = {
            "operation": operation,
            "parameters": parameters
        }
        payload = json.dumps(request).encode('utf-8')
        
        length_prefix = struct.pack('<I', len(payload))

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(5.0)
            s.connect((self.host, self.port))
            s.sendall(length_prefix + payload)

            length_data = s.recv(4)
            if len(length_data) < 4:
                raise Exception("Неполучен префикс длины ответа")
            
            response_length = struct.unpack('<I', length_data)[0]

            response_data = b''
            while len(response_data) < response_length:
                chunk = s.recv(response_length - len(response_data))
                if not chunk:
                    break
                response_data += chunk

            return json.loads(response_data.decode('utf-8'))


def make_copy_available(copy_id):
    client = LibraryTestClient()
    info = client.send_request("GetAllInfo")
    assert info["success"] is True

    active_loans = [
        loan for loan in info["data"]["loans"]
        if loan["CopyId"] == copy_id and loan["ReturnDate"] is None
    ]
    for loan in active_loans:
        response = client.send_request("ReturnBook", {"loanId": loan["Id"]})
        assert response["success"] is True, response["message"]


def recover_primary_if_needed(client):
    status = client.send_request("GetReplicationStatus")
    if status["success"] and status["data"]["activeRole"] == "Replica":
        recovery = client.send_request("RecoverPrimary")
        assert recovery["success"] is True, recovery["message"]


def test_1_successful_scenario():
    """Тест 1: Успешный сценарий (Поиск существующей книги)"""
    client = LibraryTestClient()
    
    response = client.send_request("SearchBook", {"query": "Толстой"})
    
    assert response["success"] is True, "Операция должна быть успешной"
    assert "Найдено книг: 1" in response["message"]
    assert len(response["data"]) == 1
    assert response["data"][0]["Title"] == "Война и мир"


def test_2_unknown_operation():
    """Тест 2: Неизвестная операция"""
    client = LibraryTestClient()
    
    response = client.send_request("DeleteAllBooks", {})
    
    assert response["success"] is False, "Неизвестная операция должна вернуть ошибку"
    assert "Неизвестная операция" in response["message"]


def test_3_invalid_data():
    """Тест 3: Некорректные данные (Попытка выдать несуществующий экземпляр)"""
    client = LibraryTestClient()
    
    response = client.send_request("BorrowBook", {"copyId": "999", "readerId": "1"})
    
    assert response["success"] is False, "Выдача несуществующего экземпляра должна завершиться ошибкой"
    assert "не найден" in response["message"].lower()


def test_4_server_unavailable():
    """Тест 4: Недоступный сервер"""
    client = LibraryTestClient(port=5999)
    
    with pytest.raises((ConnectionRefusedError, TimeoutError, Exception)):
        client.send_request("SearchBook", {"query": "test"})


def test_5_two_clients_are_processed():
    """Тест 5: Два клиента работают одновременно и оба получают ответ."""
    client_1 = LibraryTestClient()
    client_2 = LibraryTestClient()
    results = {}

    def call(client, name, operation, parameters):
        results[name] = client.send_request(operation, parameters)

    thread_1 = threading.Thread(target=call, args=(client_1, "first", "SearchBook", {"query": "Толстой"}))
    thread_2 = threading.Thread(target=call, args=(client_2, "second", "SearchBook", {"query": "Достоевский"}))

    thread_1.start()
    thread_2.start()
    thread_1.join()
    thread_2.join()

    assert results["first"]["success"] is True
    assert results["second"]["success"] is True
    assert len(results["first"]["data"]) == 1
    assert len(results["second"]["data"]) == 1


def test_6_parallel_processing_with_delay():
    """Тест 6: запрос с задержкой не блокирует обработку второго клиента."""
    client_1 = LibraryTestClient()
    client_2 = LibraryTestClient()
    results = {}
    start_times = {}

    def call(client, name, operation, parameters):
        start_times[name] = time.perf_counter()
        results[name] = client.send_request(operation, parameters)
        start_times[name + "_end"] = time.perf_counter()

    thread_1 = threading.Thread(
        target=call,
        args=(client_1, "first", "SearchBook", {"query": "Толстой", "delayMs": 3000})
    )
    thread_1.start()
    time.sleep(0.3)

    thread_2 = threading.Thread(
        target=call,
        args=(client_2, "second", "SearchBook", {"query": "Булгаков"})
    )
    thread_2.start()

    thread_1.join()
    thread_2.join()

    assert results["first"]["success"] is True
    assert results["second"]["success"] is True
    assert start_times["second_end"] < start_times["first_end"]


def test_7_race_condition_on_single_resource():
    """Тест 7: lock не позволяет выдать одну копию двум клиентам."""
    make_copy_available(2)
    client_1 = LibraryTestClient()
    client_2 = LibraryTestClient()
    results = {}

    def borrow(client, name, reader_id):
        results[name] = client.send_request("BorrowBook", {"copyId": 2, "readerId": reader_id})

    thread_1 = threading.Thread(target=borrow, args=(client_1, "first", 1))
    thread_2 = threading.Thread(target=borrow, args=(client_2, "second", 2))

    thread_1.start()
    thread_2.start()
    thread_1.join()
    thread_2.join()

    successful = {name: result for name, result in results.items() if result["success"]}
    assert len(successful) == 1, "При одной копии успешной должна быть только одна выдача"
    loan_ids = [value["data"]["Id"] for value in successful.values()]
    assert len(set(loan_ids)) == len(loan_ids)


def test_8_time_synchronization_with_rtt():
    """Тест 8: сервер возвращает корректную UTC-метку времени."""
    response = LibraryTestClient().send_request("TimeRequest", {"delayMs": 50})
    assert response["success"] is True
    assert "serverTime" in response["data"]


def test_9_without_synchronization_prevents_double_borrow():
    """Тест 9: ограничение в БД не допускает двойную выдачу без lock."""
    make_copy_available(3)
    clients = [LibraryTestClient(), LibraryTestClient()]
    results = {}
    start = threading.Barrier(2)

    def borrow(index):
        start.wait()
        results[index] = clients[index].send_request(
            "BorrowBookNoSync",
            {"copyId": 3, "readerId": index + 1, "clientName": f"Client {index + 1}"}
        )

    threads = [threading.Thread(target=borrow, args=(index,)) for index in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sum(result["success"] for result in results.values()) == 1


def test_10_semaphore_allows_only_one_borrow():
    """Тест 10: SemaphoreSlim с лимитом 1 не допускает двойную выдачу."""
    make_copy_available(4)
    clients = [LibraryTestClient(), LibraryTestClient()]
    results = {}

    def borrow(index):
        results[index] = clients[index].send_request(
            "BorrowBookSemaphore",
            {"copyId": 4, "readerId": index + 1, "clientName": f"Client {index + 1}"}
        )

    threads = [threading.Thread(target=borrow, args=(index,)) for index in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sum(result["success"] for result in results.values()) == 1


def test_11_composite_transaction_commits_all_changes():
    """Составная операция сохраняет обе записи после COMMIT."""
    client = LibraryTestClient()
    before = client.send_request("GetAllInfo")
    assert before["success"] is True
    previous_loan_ids = {loan["Id"] for loan in before["data"]["loans"]}
    previous_fine_ids = {fine["Id"] for fine in before["data"]["fines"]}
    copy_id = before["data"]["copies"][0]["Id"]

    response = client.send_request("DemoLoanTransaction", {
        "copyId": copy_id,
        "readerId": 1,
        "clientName": "Commit test",
        "failAfterInsert": False
    })

    assert response["success"] is True, response["message"]
    after = client.send_request("GetAllInfo")
    assert after["success"] is True
    new_loans = [loan for loan in after["data"]["loans"] if loan["Id"] not in previous_loan_ids]
    new_fines = [fine for fine in after["data"]["fines"] if fine["Id"] not in previous_fine_ids]
    assert len(new_loans) == 1
    assert len(new_fines) == 1
    assert new_fines[0]["LoanId"] == new_loans[0]["Id"]


def test_12_failed_transaction_leaves_no_partial_changes():
    """Ошибка после первой операции выполняет ROLLBACK без частичных записей."""
    client = LibraryTestClient()
    before = client.send_request("GetAllInfo")
    assert before["success"] is True
    previous_loan_ids = {loan["Id"] for loan in before["data"]["loans"]}
    previous_fine_ids = {fine["Id"] for fine in before["data"]["fines"]}
    copy_id = before["data"]["copies"][0]["Id"]

    response = client.send_request("DemoLoanTransaction", {
        "copyId": copy_id,
        "readerId": 1,
        "clientName": "Rollback test",
        "failAfterInsert": True
    })

    assert response["success"] is False
    after = client.send_request("GetAllInfo")
    assert after["success"] is True
    assert {loan["Id"] for loan in after["data"]["loans"]} == previous_loan_ids
    assert {fine["Id"] for fine in after["data"]["fines"]} == previous_fine_ids


def test_13_failed_operation_without_transaction_leaves_partial_change():
    """Без транзакции первая вставка сохраняется до искусственной ошибки."""
    client = LibraryTestClient()
    before = client.send_request("GetAllInfo")
    assert before["success"] is True
    previous_loan_ids = {loan["Id"] for loan in before["data"]["loans"]}
    previous_fine_ids = {fine["Id"] for fine in before["data"]["fines"]}
    copy_id = before["data"]["copies"][0]["Id"]

    response = client.send_request("DemoLoanWithoutTransaction", {
        "copyId": copy_id,
        "readerId": 1,
        "clientName": "No transaction failure test",
        "failAfterInsert": True
    })

    assert response["success"] is False
    after = client.send_request("GetAllInfo")
    assert after["success"] is True
    new_loans = [loan for loan in after["data"]["loans"] if loan["Id"] not in previous_loan_ids]
    new_fines = [fine for fine in after["data"]["fines"] if fine["Id"] not in previous_fine_ids]
    assert len(new_loans) == 1
    assert new_fines == []


def test_14_successful_operation_without_transaction_saves_both_changes():
    """Без ошибки обе отдельные операции сохраняются и без транзакции."""
    client = LibraryTestClient()
    before = client.send_request("GetAllInfo")
    assert before["success"] is True
    previous_loan_ids = {loan["Id"] for loan in before["data"]["loans"]}
    previous_fine_ids = {fine["Id"] for fine in before["data"]["fines"]}
    copy_id = before["data"]["copies"][0]["Id"]

    response = client.send_request("DemoLoanWithoutTransaction", {
        "copyId": copy_id,
        "readerId": 1,
        "clientName": "No transaction success test",
        "failAfterInsert": False
    })

    assert response["success"] is True, response["message"]
    after = client.send_request("GetAllInfo")
    assert after["success"] is True
    new_loans = [loan for loan in after["data"]["loans"] if loan["Id"] not in previous_loan_ids]
    new_fines = [fine for fine in after["data"]["fines"] if fine["Id"] not in previous_fine_ids]
    assert len(new_loans) == 1
    assert len(new_fines) == 1
    assert new_fines[0]["LoanId"] == new_loans[0]["Id"]


def test_15_replica_can_be_synchronized_and_serve_reads():
    """Primary and Replica start in the same state and Replica serves client requests."""
    client = LibraryTestClient()
    status = client.send_request("GetReplicationStatus")
    assert status["success"] is True
    assert status["data"]["primary"]["state"] == "Online"
    assert status["data"]["replica"]["state"] == "Online"

    sync = client.send_request("SynchronizeReplica")
    assert sync["success"] is True, sync["message"]
    primary_data = client.send_request("GetAllInfo")
    assert primary_data["success"] is True

    try:
        failover = client.send_request("FailoverToReplica")
        assert failover["success"] is True, failover["message"]
        replica_data = client.send_request("GetAllInfo")
        assert replica_data["success"] is True
        assert replica_data["data"] == primary_data["data"]
    finally:
        recover_primary_if_needed(client)


def test_16_successful_change_is_replicated_before_failover():
    """A committed write reaches Replica and remains visible after failover."""
    client = LibraryTestClient()
    before = client.send_request("GetAllInfo")
    assert before["success"] is True
    copy_id = before["data"]["copies"][0]["Id"]
    previous_loan_ids = {loan["Id"] for loan in before["data"]["loans"]}

    write = client.send_request("DemoLoanTransaction", {
        "copyId": copy_id,
        "readerId": 1,
        "clientName": "Replication test",
        "failAfterInsert": False
    })
    assert write["success"] is True, write["message"]
    assert write["replication"]["success"] is True, write["replication"]["message"]
    loan_id = write["data"]["loanId"]

    try:
        failover = client.send_request("FailoverToReplica")
        assert failover["success"] is True, failover["message"]
        replica_data = client.send_request("GetAllInfo")
        assert replica_data["success"] is True
        assert loan_id in {loan["Id"] for loan in replica_data["data"]["loans"]}
        assert len({loan["Id"] for loan in replica_data["data"]["loans"]} - previous_loan_ids) == 1
    finally:
        recover_primary_if_needed(client)


def test_17_client_request_succeeds_after_manual_failover_and_recovery():
    """Reads work through the existing client protocol before and after role recovery."""
    client = LibraryTestClient()
    assert client.send_request("SynchronizeReplica")["success"] is True

    try:
        failover = client.send_request("FailoverToReplica")
        assert failover["success"] is True, failover["message"]
        assert failover["data"]["activeRole"] == "Replica"

        response = client.send_request("SearchBook", {"query": "Толстой"})
        assert response["success"] is True
        assert response["data"][0]["Title"] == "Война и мир"
    finally:
        recover_primary_if_needed(client)

    status = client.send_request("GetReplicationStatus")
    assert status["success"] is True
    assert status["data"]["activeRole"] == "Primary"
