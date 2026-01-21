import socket
import netifaces

# Конфигурация клиента
CLIENT_CONFIG = {
    # Автоматическое определение текущей сети
    'local_network': None,  # Будет определена автоматически
    
    # Настройки сканирования
    'ports_to_scan': [22, 80, 443, 3389, 8080, 8443],  # Порты для сканирования
    'threads': 50,  # Количество потоков для сканирования
    'timeout': 2,  # Таймаут в секундах
    
    # Конфигурация сканирования
    'scan_from_user_choice': False,  # True - использовать указанный пользователем IP, False - использовать полученный с сервера
    'user_start_ip': '192.168.1.1',  # IP для начала сканирования (если выбрано пользователем)
}

# Конфигурация сервера
SERVER_CONFIG = {
    'host': '0.0.0.0',
    'port': 7031,
    'data_folder': 'scan_data',  # Папка для хранения CSV файлов
    'debug': True,
}

def get_local_network():
    """Автоматически определяет локальную сеть"""
    try:
        # Получаем все интерфейсы
        interfaces = netifaces.interfaces()
        
        for interface in interfaces:
            try:
                addresses = netifaces.ifaddresses(interface)
                if netifaces.AF_INET in addresses:
                    for addr_info in addresses[netifaces.AF_INET]:
                        if 'addr' in addr_info and 'netmask' in addr_info:
                            ip = addr_info['addr']
                            netmask = addr_info['netmask']
                            
                            # Пропускаем localhost и docker сети
                            if ip.startswith('127.') or ip.startswith('172.') or ip.startswith('docker'):
                                continue
                            
                            if ip and netmask:
                                # Преобразуем в сеть /16
                                ip_parts = ip.split('.')
                                return f"{ip_parts[0]}.{ip_parts[1]}.0.0/16"
            except:
                continue
    except:
        pass
    
    # Если не удалось определить, возвращаем дефолтную сеть
    return "192.168.0.0/16"

# Определяем локальную сеть для клиента
CLIENT_CONFIG['local_network'] = get_local_network()

# # Глобальные настройки
# try:
#     SERVER_URL = f"http://localhost:{SERVER_CONFIG['port']}"
# except:
SERVER_URL = "http://nmapscan.oxnack.com:80"