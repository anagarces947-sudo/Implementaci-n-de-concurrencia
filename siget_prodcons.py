"""Simulación Productor-Consumidor adaptada al SIGET
- Productores: Sensores de tráfico (generan datos)
- Consumidores: Módulos de análisis (procesan datos)
- Búfer acotado implementado con lista + semáforos (empty, full) + mutex
- Evita condiciones de carrera y pérdida de datos."""
import threading
import time
import random
from collections import deque
BUFFER_CAPACITY = 5         
NUM_PRODUCERS = 3           
NUM_CONSUMERS = 2           
ITEMS_PER_PRODUCER = 10    
PRODUCE_DELAY = (0.1, 0.6) 
CONSUME_DELAY = (0.2, 0.8)  
empty_slots = threading.Semaphore(BUFFER_CAPACITY)  
full_slots = threading.Semaphore(0)               
mutex = threading.Lock()                           
buffer = deque()
item_id_lock = threading.Lock()
global_item_id = 0
producers_done = threading.Event()
active_producers = NUM_PRODUCERS
active_producers_lock = threading.Lock()
def generar_item(producer_name):
    """Genera un diccionario que representa un paquete de datos del sensor."""
    global global_item_id
    with item_id_lock:
        global_item_id += 1
        iid = global_item_id
    timestamp = time.time()
    tamano = random.randint(50, 500)            
    prioridad = random.choice([1, 2, 3])       
    item = {
        "id": iid,
        "origen": producer_name,
        "timestamp": timestamp,
        "tamano": tamano,
        "prioridad": prioridad
    }
    return item
def productor(name, count):
    global active_producers
    for _ in range(count):
        time.sleep(random.uniform(*PRODUCE_DELAY))
        item = generar_item(name)
        empty_slots.acquire()
        with mutex:
            buffer.append(item)
            print(f"[{time.strftime('%H:%M:%S')}] {name} PRODUCE -> id={item['id']}, prioridad={item['prioridad']}, tam={item['tamano']}. Buffer={len(buffer)}/{BUFFER_CAPACITY}")
        full_slots.release()
    with active_producers_lock:
        active_producers -= 1
        if active_producers == 0:
            producers_done.set()
def consumidor(name):
    """Consumidor intenta extraer items indefinidamente hasta que todos los productores
    han terminado y el búfer está vacío. Esto evita bloqueo permanente."""
    while True:
        acquired = full_slots.acquire(timeout=1.0)
        if not acquired:
            if producers_done.is_set() and len(buffer) == 0:
                print(f"[{time.strftime('%H:%M:%S')}] {name} detecta fin de productores y buffer vacío. Consumidor finaliza.")
                break
            else:
                continue
        with mutex:
            if len(buffer) == 0:
                print(f"[{time.strftime('%H:%M:%S')}] {name} encontró buffer vacío tras adquirir semaphore (condición de carrera evitada).")
                continue
            item = buffer.popleft()
            print(f"[{time.strftime('%H:%M:%S')}] {name} CONSUME <- id={item['id']}, origen={item['origen']}, prioridad={item['prioridad']}. Buffer={len(buffer)}/{BUFFER_CAPACITY}")
        empty_slots.release()
        time.sleep(random.uniform(*CONSUME_DELAY))
        proceso_resultado = f"analizado (id={item['id']}) por {name}"
        print(f"[{time.strftime('%H:%M:%S')}] {name} PROCESADO -> id={item['id']}, resultado={proceso_resultado}")
def main():
    producers = []
    consumers = []
    for i in range(NUM_PRODUCERS):
        t = threading.Thread(target=productor, args=(f"Sensor_{i+1}", ITEMS_PER_PRODUCER))
        producers.append(t)
    for j in range(NUM_CONSUMERS):
        t = threading.Thread(target=consumidor, args=(f"Analizador_{j+1}",))
        consumers.append(t)
    for c in consumers:
        c.start()
    for p in producers:
        p.start()
    for p in producers:
        p.join()
    for c in consumers:
        c.join()
    print("Simulación finalizada. Todos los items producidos han sido consumidos.")
if __name__ == "__main__":
    main()
