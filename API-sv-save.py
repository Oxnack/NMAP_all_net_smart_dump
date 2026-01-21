from flask import Flask, request, jsonify, send_file
import os
import csv
import threading
from datetime import datetime
from config import SERVER_CONFIG

app = Flask(__name__)

# Создаем папку для данных если её нет
if not os.path.exists(SERVER_CONFIG['data_folder']):
    os.makedirs(SERVER_CONFIG['data_folder'])

def get_network_filename(network_name):
    """Получаем путь к файлу для указанной сети"""
    # Очищаем имя сети от небезопасных символов
    safe_name = "".join(c for c in network_name if c.isalnum() or c in ['-', '_', '.'])
    return os.path.join(SERVER_CONFIG['data_folder'], f"{safe_name}.csv")

@app.route('/<network_name>', methods=['GET'])
def get_network_data(network_name):
    """Получение данных по сети"""
    filename = get_network_filename(network_name)
    
    if not os.path.exists(filename):
        return jsonify({
            "status": "error",
            "message": "Network not found",
            "last_ip": None,
            "data": []
        })
    
    try:
        with open(filename, 'r', newline='', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            data = list(reader)
            
        # Находим последний IP
        last_ip = None
        if data:
            # Ищем IP с максимальным последним октетом
            ips = [row['ip'] for row in data if 'ip' in row]
            if ips:
                # Сортируем по IP
                ips_sorted = sorted(ips, key=lambda x: [int(i) for i in x.split('.')])
                last_ip = ips_sorted[-1]
        
        return jsonify({
            "status": "success",
            "network": network_name,
            "last_ip": last_ip,
            "data": data[-100:]  # Возвращаем последние 100 записей
        })
    except Exception as e:
        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500

@app.route('/<network_name>', methods=['POST'])
def post_network_data(network_name):
    """Добавление новых данных в сеть"""
    if not request.is_json:
        return jsonify({"status": "error", "message": "Content-Type must be application/json"}), 400
    
    data = request.json
    
    if not isinstance(data, list):
        return jsonify({"status": "error", "message": "Data must be a list"}), 400
    
    filename = get_network_filename(network_name)
    file_exists = os.path.exists(filename)
    
    try:
        # Создаем блокировку для записи
        lock = threading.Lock()
        with lock:
            with open(filename, 'a' if file_exists else 'w', newline='', encoding='utf-8') as f:
                fieldnames = ['ip', 'ports', 'timestamp', 'hostname']
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                
                if not file_exists:
                    writer.writeheader()
                
                for item in data:
                    # Добавляем timestamp если его нет
                    if 'timestamp' not in item:
                        item['timestamp'] = datetime.now().isoformat()
                    
                    # Записываем только если есть порты
                    if 'ports' in item and item['ports']:
                        writer.writerow(item)
        
        return jsonify({
            "status": "success",
            "message": f"Added {len(data)} records",
            "network": network_name
        })
    except Exception as e:
        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500

@app.route('/')
def index():
    """Главная страница со списком сетей"""
    networks = []
    for filename in os.listdir(SERVER_CONFIG['data_folder']):
        if filename.endswith('.csv'):
            network_name = filename[:-4]
            filepath = os.path.join(SERVER_CONFIG['data_folder'], filename)
            size = os.path.getsize(filepath)
            networks.append({
                'name': network_name,
                'size': size,
                'url': f'/{network_name}'
            })
    
    return jsonify({
        "status": "success",
        "networks": networks
    })

if __name__ == '__main__':
    print(f"Starting server on {SERVER_CONFIG['host']}:{SERVER_CONFIG['port']}")
    print(f"Data folder: {SERVER_CONFIG['data_folder']}")
    app.run(
        host=SERVER_CONFIG['host'],
        port=SERVER_CONFIG['port'],
        debug=SERVER_CONFIG['debug']
    )