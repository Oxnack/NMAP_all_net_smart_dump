import socket
import threading
import time
import json
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from ipaddress import ip_network, IPv4Address
from config import CLIENT_CONFIG, SERVER_URL, get_local_network
import sys

class NetworkScanner:
    def __init__(self):
        self.network_name = self.get_network_name()
        self.results = []
        self.lock = threading.Lock()
        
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
        open_ports = []
        hostname = None
        
        # Пробуем получить hostname
        try:
            hostname = socket.gethostbyaddr(ip)[0]
        except:
            pass
        
        # Проверяем порты
        for port in ports:
            if self.check_port(ip, port, CLIENT_CONFIG['timeout']):
                open_ports.append(port)
        
        # Если есть открытые порты, сохраняем результат
        if open_ports:
            with self.lock:
                self.results.append({
                    'ip': ip,
                    'ports': ','.join(map(str, open_ports)),
                    'hostname': hostname or '',
                    'timestamp': time.strftime('%Y-%m-%d %H:%M:%S')
                })
                print(f"[+] {ip} - открытые порты: {open_ports} {f'({hostname})' if hostname else ''}")
            return True
        
        return False
    
    def get_start_ip(self):
        """Определяет IP с которого начать сканирование"""
        if CLIENT_CONFIG['scan_from_user_choice']:
            # Используем выбор пользователя
            start_ip = CLIENT_CONFIG['user_start_ip']
            print(f"[*] Используем IP пользователя: {start_ip}")
        else:
            # Пытаемся получить с сервера
            try:
                response = requests.get(f"{SERVER_URL}/{self.network_name}")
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
            except:
                # Берем первый IP сети
                network = ip_network(CLIENT_CONFIG['local_network'], strict=False)
                start_ip = str(list(network.hosts())[0])
                print(f"[*] Ошибка подключения к серверу, начинаем с первого IP: {start_ip}")
        
        return start_ip
    
    def scan_network(self):
        """Сканирует сеть"""
        print(f"[*] Начинаем сканирование сети: {CLIENT_CONFIG['local_network']}")
        print(f"[*] Имя сети: {self.network_name}")
        print(f"[*] Порты для сканирования: {CLIENT_CONFIG['ports_to_scan']}")
        print(f"[*] Количество потоков: {CLIENT_CONFIG['threads']}")
        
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
        
        # Сканируем в многопоточном режиме
        with ThreadPoolExecutor(max_workers=CLIENT_CONFIG['threads']) as executor:
            futures = []
            
            for ip in ips_to_scan:
                future = executor.submit(
                    self.scan_ip,
                    ip,
                    CLIENT_CONFIG['ports_to_scan']
                )
                futures.append(future)
            
            # Ожидаем завершения
            completed = 0
            for future in as_completed(futures):
                completed += 1
                if completed % 100 == 0:
                    print(f"[*] Прогресс: {completed}/{len(ips_to_scan)} IP отсканировано")
        
        print(f"[*] Сканирование завершено!")
        print(f"[*] Найдено хостов с открытыми портами: {len(self.results)}")
        
        # Отправляем результаты на сервер
        if self.results:
            self.send_results_to_server()
    
    def send_results_to_server(self):
        """Отправляет результаты на сервер"""
        print(f"[*] Отправка результатов на сервер...")
        
        try:
            response = requests.post(
                f"{SERVER_URL}/{self.network_name}",
                json=self.results,
                headers={'Content-Type': 'application/json'},
                timeout=10
            )
            
            if response.status_code == 200:
                print(f"[+] Результаты успешно отправлены на сервер")
                print(f"    Ответ сервера: {response.json().get('message')}")
            else:
                print(f"[-] Ошибка отправки: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"[-] Ошибка подключения к серверу: {e}")
            print(f"[*] Сохраняем результаты локально...")
            self.save_results_locally()
    
    def save_results_locally(self):
        """Сохраняет результаты локально если сервер недоступен"""
        filename = f"scan_results_{self.network_name}_{time.strftime('%Y%m%d_%H%M%S')}.json"
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(self.results, f, indent=2, ensure_ascii=False)
        print(f"[+] Результаты сохранены в файл: {filename}")

def main():
    """Основная функция"""
    print("=" * 50)
    print("Network Scanner Client")
    print("=" * 50)
    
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
    
    input("\nНажмите Enter для начала сканирования или Ctrl+C для отмены...")
    
    try:
        scanner = NetworkScanner()
        scanner.scan_network()
    except KeyboardInterrupt:
        print("\n[*] Сканирование прервано пользователем")
    except Exception as e:
        print(f"\n[!] Критическая ошибка: {e}")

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