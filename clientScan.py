import socket
import threading
import time
import json
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from ipaddress import ip_network, IPv4Address
from config import CLIENT_CONFIG, SERVER_URL, get_local_network
import sys
from queue import Queue
import signal

class NetworkScanner:
    def __init__(self):
        self.network_name = self.get_network_name()
        self.results = []
        self.pending_results = []  # Результаты, ожидающие отправки
        self.results_lock = threading.Lock()
        self.send_lock = threading.Lock()
        
        # Очередь для отправки результатов
        self.send_queue = Queue()
        
        # Статистика
        self.stats = {
            'total_scanned': 0,
            'found_with_ports': 0,
            'last_sent_time': 0,
            'sent_batches': 0,
            'errors': 0
        }
        self.stats_lock = threading.Lock()
        
        # Флаги управления
        self.is_running = True
        self.send_interval = 30  # Отправлять результаты каждые 30 секунд
        self.batch_size = 10  # Минимальный размер батча для отправки
        
        # Захватываем Ctrl+C
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Обработчик сигналов для graceful shutdown"""
        print(f"\n[*] Получен сигнал {signum}. Завершаем работу...")
        self.is_running = False
        self.send_all_results()
    
    def get_network_name(self):
        """Получаем имя сети из имени компьютера или дефолтное"""
        try:
            import platform
            node_name = platform.node()
            if node_name:
                return node_name.split('.')[0]
        except:
            pass
        return "Unknown-Network"
    
    def check_port(self, ip, port, timeout=2):
        """Проверяет доступность порта"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            result = sock.connect_ex((ip, port))
            sock.close()
            return result == 0
        except:
            return False
    
    def scan_ip(self, ip, ports):
        """Сканирует IP адрес на указанные порты"""
        if not self.is_running:
            return False
        
        open_ports = []
        hostname = None
        
        # Пробуем получить hostname
        try:
            if self.is_running:
                hostname = socket.gethostbyaddr(ip)[0]
        except:
            pass
        
        # Проверяем порты
        for port in ports:
            if not self.is_running:
                return False
            if self.check_port(ip, port, CLIENT_CONFIG['timeout']):
                open_ports.append(port)
        
        # Обновляем статистику
        with self.stats_lock:
            self.stats['total_scanned'] += 1
        
        # Если есть открытые порты, сохраняем результат
        if open_ports:
            with self.results_lock:
                result = {
                    'ip': ip,
                    'ports': ','.join(map(str, sorted(open_ports))),
                    'hostname': hostname or '',
                    'timestamp': time.strftime('%Y-%m-%d %H:%M:%S')
                }
                self.results.append(result)
                self.pending_results.append(result)
            
            with self.stats_lock:
                self.stats['found_with_ports'] += 1
            
            print(f"[+] {ip} - порты: {open_ports} {f'({hostname})' if hostname else ''}")
            
            # Если набралось достаточно результатов для отправки
            if len(self.pending_results) >= self.batch_size:
                self.send_pending_results()
            
            return True
        
        return False
    
    def send_pending_results(self):
        """Отправляет накопившиеся результаты на сервер"""
        if not self.pending_results or not self.is_running:
            return
        
        with self.send_lock:
            if not self.pending_results:
                return
            
            # Копируем результаты для отправки
            results_to_send = self.pending_results.copy()
            self.pending_results.clear()
            
            # Пытаемся отправить
            success = self._send_to_server(results_to_send)
            
            if not success:
                # Если не удалось, возвращаем обратно в pending
                with self.results_lock:
                    self.pending_results = results_to_send + self.pending_results
    
    def _send_to_server(self, results_batch):
        """Отправляет батч результатов на сервер"""
        if not results_batch:
            return True
        
        print(f"[*] Отправка {len(results_batch)} результатов на сервер...")
        
        max_retries = 3
        for attempt in range(max_retries):
            try:
                if not self.is_running:
                    return False
                
                response = requests.post(
                    f"{SERVER_URL}/{self.network_name}",
                    json=results_batch,
                    headers={'Content-Type': 'application/json'},
                    timeout=15
                )
                
                if response.status_code == 200:
                    with self.stats_lock:
                        self.stats['sent_batches'] += 1
                        self.stats['last_sent_time'] = time.time()
                    
                    print(f"[+] Успешно отправлено {len(results_batch)} записей")
                    return True
                else:
                    print(f"[-] Попытка {attempt + 1}: Ошибка {response.status_code}")
                    
            except requests.exceptions.ConnectionError:
                print(f"[-] Попытка {attempt + 1}: Сервер недоступен")
            except requests.exceptions.Timeout:
                print(f"[-] Попытка {attempt + 1}: Таймаут подключения")
            except Exception as e:
                print(f"[-] Попытка {attempt + 1}: Ошибка: {e}")
            
            # Ждем перед повторной попыткой
            if attempt < max_retries - 1 and self.is_running:
                time.sleep(2 ** attempt)  # Экспоненциальная задержка
        
        with self.stats_lock:
            self.stats['errors'] += 1
        
        print(f"[!] Не удалось отправить {len(results_batch)} результатов после {max_retries} попыток")
        return False
    
    def send_all_results(self):
        """Отправляет все оставшиеся результаты"""
        print("[*] Отправка оставшихся результатов...")
        
        with self.send_lock:
            # Собираем все pending результаты
            with self.results_lock:
                all_pending = self.pending_results.copy()
                self.pending_results.clear()
            
            if all_pending:
                success = self._send_to_server(all_pending)
                if not success:
                    # Сохраняем локально если не удалось отправить
                    self.save_results_locally(all_pending)
    
    def background_sender(self):
        """Фоновая задача для периодической отправки результатов"""
        print("[*] Запущен фоновый отправитель результатов")
        
        while self.is_running:
            try:
                time.sleep(self.send_interval)
                
                # Проверяем, есть ли что отправлять
                with self.results_lock:
                    has_pending = len(self.pending_results) > 0
                    should_send = (len(self.pending_results) > 0 and 
                                 time.time() - self.stats['last_sent_time'] > self.send_interval)
                
                if should_send and self.is_running:
                    print(f"[*] Периодическая отправка: {len(self.pending_results)} результатов")
                    self.send_pending_results()
                    
            except Exception as e:
                print(f"[!] Ошибка в фоновом отправителе: {e}")
    
    def get_start_ip(self):
        """Определяет IP с которого начать сканирование"""
        if CLIENT_CONFIG['scan_from_user_choice']:
            # Используем выбор пользователя
            start_ip = CLIENT_CONFIG['user_start_ip']
            print(f"[*] Используем IP пользователя: {start_ip}")
        else:
            # Пытаемся получить с сервера
            try:
                response = requests.get(f"{SERVER_URL}/{self.network_name}", timeout=10)
                if response.status_code == 200:
                    data = response.json()
                    if data.get('last_ip'):
                        start_ip = data['last_ip']
                        print(f"[*] Получен последний IP с сервера: {start_ip}")
                    else:
                        # Берем первый IP сети
                        network = ip_network(CLIENT_CONFIG['local_network'], strict=False)
                        start_ip = str(list(network.hosts())[0])
                        print(f"[*] Начинаем с первого IP сети: {start_ip}")
                else:
                    # Берем первый IP сети
                    network = ip_network(CLIENT_CONFIG['local_network'], strict=False)
                    start_ip = str(list(network.hosts())[0])
                    print(f"[*] Сервер недоступен, начинаем с первого IP: {start_ip}")
            except Exception as e:
                # Берем первый IP сети
                network = ip_network(CLIENT_CONFIG['local_network'], strict=False)
                start_ip = str(list(network.hosts())[0])
                print(f"[*] Ошибка подключения к серверу ({e}), начинаем с первого IP: {start_ip}")
        
        return start_ip
    
    def print_progress(self):
        """Печатает прогресс сканирования"""
        start_time = time.time()
        
        while self.is_running:
            time.sleep(5)  # Обновляем каждые 5 секунд
            
            with self.stats_lock:
                elapsed = time.time() - start_time
                total_scanned = self.stats['total_scanned']
                found = self.stats['found_with_ports']
                sent_batches = self.stats['sent_batches']
                errors = self.stats['errors']
            
            if total_scanned > 0:
                ips_per_sec = total_scanned / elapsed if elapsed > 0 else 0
                
                print(f"\n[Прогресс] Сканировано: {total_scanned} IP | "
                      f"Найдено: {found} | "
                      f"Отправлено батчей: {sent_batches} | "
                      f"Ошибок: {errors} | "
                      f"Скорость: {ips_per_sec:.1f} IP/сек | "
                      f"Время: {elapsed:.0f}с")
                print("-" * 80)
    
    def scan_network(self):
        """Сканирует сеть"""
        print(f"[*] Начинаем сканирование сети: {CLIENT_CONFIG['local_network']}")
        print(f"[*] Имя сети: {self.network_name}")
        print(f"[*] Порты для сканирования: {CLIENT_CONFIG['ports_to_scan']}")
        print(f"[*] Количество потоков: {CLIENT_CONFIG['threads']}")
        print(f"[*] Интервал отправки: {self.send_interval} секунд")
        print(f"[*] Размер батча: {self.batch_size} записей")
        
        # Получаем сеть для сканирования
        network = ip_network(CLIENT_CONFIG['local_network'], strict=False)
        
        # Получаем стартовый IP
        start_ip_str = self.get_start_ip()
        
        try:
            start_ip = IPv4Address(start_ip_str)
        except:
            print(f"[!] Неверный стартовый IP: {start_ip_str}")
            start_ip = list(network.hosts())[0]
        
        # Преобразуем все IP в список
        all_ips = [str(ip) for ip in network.hosts()]
        
        # Находим индекс стартового IP
        try:
            start_index = all_ips.index(str(start_ip))
        except ValueError:
            start_index = 0
        
        # Берем IP начиная со стартового
        ips_to_scan = all_ips[start_index:]
        
        print(f"[*] Всего IP для сканирования: {len(ips_to_scan)}")
        print(f"[*] Начинаем сканирование с IP: {ips_to_scan[0] if ips_to_scan else 'N/A'}")
        print("\n" + "=" * 80)
        
        # Запускаем фоновые задачи
        sender_thread = threading.Thread(target=self.background_sender, daemon=True)
        progress_thread = threading.Thread(target=self.print_progress, daemon=True)
        
        sender_thread.start()
        progress_thread.start()
        
        # Сканируем в многопоточном режиме
        try:
            with ThreadPoolExecutor(max_workers=CLIENT_CONFIG['threads']) as executor:
                futures = []
                
                for ip in ips_to_scan:
                    if not self.is_running:
                        break
                    
                    future = executor.submit(
                        self.scan_ip,
                        ip,
                        CLIENT_CONFIG['ports_to_scan']
                    )
                    futures.append(future)
                
                # Ожидаем завершения всех задач
                for future in as_completed(futures):
                    try:
                        future.result(timeout=0.1)
                    except:
                        pass
                    
                    if not self.is_running:
                        executor.shutdown(wait=False)
                        break
        
        except KeyboardInterrupt:
            print("\n[*] Прерывание пользователем")
            self.is_running = False
        except Exception as e:
            print(f"[!] Ошибка при сканировании: {e}")
            self.is_running = False
        
        # Завершаем работу
        print("\n[*] Завершение сканирования...")
        
        # Отправляем все оставшиеся результаты
        self.send_all_results()
        
        # Печатаем итоговую статистику
        self.print_final_stats()
    
    def print_final_stats(self):
        """Печатает итоговую статистику"""
        print("\n" + "=" * 80)
        print("ИТОГОВАЯ СТАТИСТИКА:")
        print("=" * 80)
        
        with self.stats_lock:
            print(f"Всего отсканировано IP: {self.stats['total_scanned']}")
            print(f"Найдено хостов с открытыми портами: {self.stats['found_with_ports']}")
            print(f"Отправлено батчей на сервер: {self.stats['sent_batches']}")
            print(f"Ошибок отправки: {self.stats['errors']}")
        
        with self.results_lock:
            print(f"Всего собрано результатов: {len(self.results)}")
            print(f"Осталось неотправленных: {len(self.pending_results)}")
        
        if len(self.pending_results) > 0:
            print("\n[!] Внимание: остались неотправленные результаты!")
            self.save_results_locally(self.pending_results)
    
    def save_results_locally(self, results):
        """Сохраняет результаты локально если сервер недоступен"""
        if not results:
            return
        
        filename = f"scan_results_{self.network_name}_{time.strftime('%Y%m%d_%H%M%S')}.json"
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(results, f, indent=2, ensure_ascii=False)
            print(f"[+] Результаты сохранены локально: {filename}")
        except Exception as e:
            print(f"[!] Не удалось сохранить результаты: {e}")

def main():
    """Основная функция"""
    print("=" * 80)
    print("NETWORK SCANNER CLIENT v2.0")
    print("=" * 80)
    
    # Показываем текущую конфигурацию
    print(f"\nТекущая конфигурация:")
    print(f"  Локальная сеть: {CLIENT_CONFIG['local_network']}")
    print(f"  Порты для сканирования: {CLIENT_CONFIG['ports_to_scan']}")
    print(f"  Потоки: {CLIENT_CONFIG['threads']}")
    print(f"  Таймаут: {CLIENT_CONFIG['timeout']}с")
    print(f"  Режим сканирования: {'по выбору пользователя' if CLIENT_CONFIG['scan_from_user_choice'] else 'с последнего IP с сервера'}")
    if CLIENT_CONFIG['scan_from_user_choice']:
        print(f"  Стартовый IP: {CLIENT_CONFIG['user_start_ip']}")
    print(f"  Сервер: {SERVER_URL}")
    print(f"  Интервал отправки: 30 секунд")
    print(f"  Размер батча: 10 записей")
    
    print("\nУправление:")
    print("  Ctrl+C - остановить сканирование и отправить все результаты")
    print("  Результаты отправляются автоматически каждые 30 секунд или при накоплении 10 записей")
    
    input("\nНажмите Enter для начала сканирования...")
    
    try:
        scanner = NetworkScanner()
        scanner.scan_network()
    except KeyboardInterrupt:
        print("\n[*] Сканирование прервано")
    except Exception as e:
        print(f"\n[!] Критическая ошибка: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    # Проверяем зависимости
    try:
        import netifaces
    except ImportError:
        print("[!] Требуется установить netifaces:")
        print("    pip install netifaces")
        sys.exit(1)
    
    try:
        import requests
    except ImportError:
        print("[!] Требуется установить requests:")
        print("    pip install requests")
        sys.exit(1)
    
    main()