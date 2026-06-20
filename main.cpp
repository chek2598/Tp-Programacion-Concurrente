#include <iostream>
#include "WaitingQueue.h"
#include "ProcessingQueue.h"
#include "Semaforo.h"
#include <mutex>
#include <thread>
#include <chrono>
#include <vector>
#include <queue>

using namespace std;

long long esperaTotalAlta = 0;
long long esperaTotalBaja = 0;
int cantidadAlta = 0;
int cantidadBaja = 0;

int cantidadReacondicionados = 0;
mutex mtx_reacondicionados;

bool produccionFinalizada = false;
int productoresFinalizados = 0;

int cantidadProductores;
int cantidadConsumidores;
int paquetesTotales;
int consumidos = 0;
int escenario;

int porcentajeAbierto = 20;

const int T_WAITING = 90;
const int T_DESPACHO = 420;
const int T_CINTA = 550;
const int T_CONSUMO = 270;

Semaforo hay_paquetes_waiting;
Semaforo hay_espacio_cinta;
Semaforo hay_paquetes_cinta;
Semaforo hay_paquetes_reacondicionar;

mutex mtx_waiting;
mutex mtx_processing;
mutex mtx_contador;
mutex mtx_consumidos;
mutex mtx_cout;
mutex mtx_productores;
mutex mtx_metricas;

std::queue<Paquete> reconditioning_queue;
mutex mtx_reconditioning;

int contador_global = 0;
int consecutivosAlta = 0;

void productor (WaitingQueue& waiting, int cantPaquetes);
void despachador(WaitingQueue& waiting, ProcessingQueue& processing);
void consumidor(ProcessingQueue& processing);
void reacondicionador(ProcessingQueue& processing);

int main()
{
    vector<thread> productores;
    vector<thread> consumidores;
    int configuracion;

    cout << " ========== CONFIGURACION ==========" << endl;
    cout << " - Configuracion A: 1 Productor y 2 Consumidores" << endl;
    cout << " - Configuracion B: 3 Productores y 1 consumidor" << endl;
    cout << " - Configuracion C: 3 Productores y 3 Consumidores" << endl;
    cout << "Seleccione configuracion (1 al 3): ";

    while(!(cin>>configuracion)) {
        cout << "Valor no valido, ingrese nuevamente: ";
        cin.clear(); cin.ignore(10000, '\n');
    }

    if(configuracion == 1) { cantidadProductores = 1; cantidadConsumidores = 2; }
    else if(configuracion == 2) { cantidadProductores = 3; cantidadConsumidores = 1; }
    else { cantidadProductores = 3; cantidadConsumidores = 3; }

    cout << " \n========== ESCENARIO ==========" << endl;
    cout << "1 - Carga masiva (1550 paquetes)" << endl;
    cout << "2 - Vacuidad (0 paquetes)" << endl;
    cout << "3 - Saturacion (8 paquetes alta prioridad)" << endl;
    cout << "4 - Anti-starvation" << endl;
    cout << "Seleccione escenario (1 al 4): ";

    while(!(cin >> escenario)) {
        cout << "Valor no valido, ingrese nuevamente: ";
        cin.clear(); cin.ignore(10000, '\n');
    }

    if(escenario == 1) paquetesTotales = 1550;
    else if(escenario == 2) paquetesTotales = 0;
    else if(escenario == 3) paquetesTotales = 8;
    else paquetesTotales = 50;

    int paquetesPorProductor = paquetesTotales / cantidadProductores;
    int resto = paquetesTotales % cantidadProductores;

    init(hay_paquetes_waiting, 0);
    init(hay_espacio_cinta, 5);
    init(hay_paquetes_cinta, 0);
    init(hay_paquetes_reacondicionar, 0);

    WaitingQueue waiting;
    ProcessingQueue processing;

    for(int i=0; i<cantidadProductores; i++) {
        int extra = (i == 0) ? resto : 0;
        productores.emplace_back(productor, ref(waiting), paquetesPorProductor + extra);
    }

    thread desp(despachador, ref(waiting), ref(processing));

    for(int i=0; i<cantidadConsumidores; i++) {
        consumidores.emplace_back(consumidor, ref(processing));
    }

    thread reac(reacondicionador, ref(processing));

    for(auto& p : productores) p.join();
    desp.join();
    for(auto& c : consumidores) c.join();
    reac.join();

    cout << "\n========== METRICAS ==========\n";
    cout << "Paquetes producidos originariamente: " << contador_global << endl;
    cout << "Paquetes que requirieron reacondicionamiento: " << cantidadReacondicionados << endl;
    if(cantidadAlta > 0) cout << "Espera promedio prioridad ALTA: " << (esperaTotalAlta / cantidadAlta) << " ms" << endl;
    if(cantidadBaja > 0) cout << "Espera promedio prioridad BAJA: " << (esperaTotalBaja / cantidadBaja) << " ms" << endl;

    return 0;
}

void productor (WaitingQueue& waiting, int cantPaquetes)
{
    for(int i = 0; i < cantPaquetes ; i++) {
        mtx_contador.lock();
        int id = contador_global;
        contador_global++;
        mtx_contador.unlock();

        int prioridad = (escenario == 3) ? 1 : ((escenario == 4) ? ((id == 25) ? 0 : 1) : rand() % 2);
        Paquete p(id, prioridad);

        std::this_thread::sleep_for(std::chrono::milliseconds(T_WAITING));

        mtx_waiting.lock();
        waiting.agregarPaquete(p);
        mtx_waiting.unlock();

        signal(hay_paquetes_waiting);
    }

    mtx_productores.lock();
    productoresFinalizados++;
    if(productoresFinalizados == cantidadProductores) {
        produccionFinalizada = true;
        signal(hay_paquetes_waiting);
        mtx_cout.lock();
        cout << "\n Produccion finalizada\n" << endl;
        mtx_cout.unlock();
    }
    mtx_productores.unlock();
}

void despachador(WaitingQueue& waiting, ProcessingQueue& processing)
{
    while(true) {
        wait(hay_paquetes_waiting);

        mtx_waiting.lock();
        bool waitingVacia = waiting.vacia();
        mtx_waiting.unlock();

        if(produccionFinalizada && waitingVacia) {
            for(int i = 0; i < cantidadConsumidores; i++) {
                signal(hay_paquetes_cinta);
            }
            signal(hay_paquetes_reacondicionar);

            mtx_cout.lock();
            cout << "\n Despachador finalizado\n" << endl;
            mtx_cout.unlock();
            break;
        }

        wait(hay_espacio_cinta);

        mtx_waiting.lock();
        Paquete p = waiting.obtenerSiguientePaquete();
        mtx_waiting.unlock();

        auto tiempoEspera = std::chrono::steady_clock::now() - p.getFechaCreacion();
        long long msEspera = std::chrono::duration_cast<std::chrono::milliseconds>(tiempoEspera).count();

        mtx_metricas.lock();
        if(p.getPrioridad() == 1) {
            esperaTotalAlta += msEspera;
            cantidadAlta++;
        } else {
            esperaTotalBaja += msEspera;
            cantidadBaja++;
        }
        mtx_metricas.unlock();

        p.setIngresoCinta(std::chrono::steady_clock::now());

        mtx_processing.lock();
        processing.agregarPaquete(p);
        mtx_processing.unlock();

        signal(hay_paquetes_cinta);

        std::this_thread::sleep_for(std::chrono::milliseconds(T_DESPACHO));
    }
}

void consumidor(ProcessingQueue& processing)
{
    while(true) {
        wait(hay_paquetes_cinta);

        mtx_processing.lock();
        if(processing.vacia() && produccionFinalizada && consumidos == paquetesTotales) {
            mtx_processing.unlock();
            break;
        }
        if(processing.vacia() && produccionFinalizada) {
            mtx_processing.unlock();
            break;
        }

        Paquete p = processing.obtenerPaquete();
        mtx_processing.unlock();

        auto tiempoEnCinta = std::chrono::steady_clock::now() - p.getIngresoCinta();
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(tiempoEnCinta).count();

        if(ms < T_CINTA) {
            std::this_thread::sleep_for(std::chrono::milliseconds(T_CINTA - ms));
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(T_CONSUMO));

        if(rand() % 100 < porcentajeAbierto) {
            mtx_reacondicionados.lock();
            cantidadReacondicionados++;
            mtx_reacondicionados.unlock();

            mtx_cout.lock();
            cout << " Paquete ID: " << p.getId() << " detectado ABIERTO. Se desvia a reacondicionamiento." << endl;
            mtx_cout.unlock();

            mtx_reconditioning.lock();
            reconditioning_queue.push(p);
            mtx_reconditioning.unlock();

            signal(hay_paquetes_reacondicionar);
            signal(hay_espacio_cinta);
        }
        else {
            signal(hay_espacio_cinta);

            mtx_consumidos.lock();
            consumidos++;
            bool esUltimo = (produccionFinalizada && consumidos == paquetesTotales);
            mtx_consumidos.unlock();

            if(esUltimo) {
                signal(hay_paquetes_reacondicionar);
                mtx_cout.lock();
                cout << " Consumidor finalizado" << endl;
                mtx_cout.unlock();
                break;
            }
        }
    }
}

void reacondicionador(ProcessingQueue& processing)
{
    while(true) {
        wait(hay_paquetes_reacondicionar);

        mtx_reconditioning.lock();
        bool colaVacia = reconditioning_queue.empty();

        if (produccionFinalizada && colaVacia && consumidos == paquetesTotales) {
            mtx_reconditioning.unlock();
            mtx_cout.lock();
            cout << " Reacondicionador finalizado" << endl;
            mtx_cout.unlock();
            break;
        }

        if (colaVacia) {
            mtx_reconditioning.unlock();
            break;
        }

        Paquete p = reconditioning_queue.front();
        reconditioning_queue.pop();
        mtx_reconditioning.unlock();

        std::this_thread::sleep_for(std::chrono::milliseconds(T_CONSUMO));

        wait(hay_espacio_cinta);

        p.setIngresoCinta(std::chrono::steady_clock::now());

        mtx_processing.lock();
        processing.agregarPaquete(p);
        mtx_processing.unlock();

        mtx_cout.lock();
        cout << "Reacondicionado Paquete ID: " << p.getId() << " fue reparado y volvio a la cinta." << endl;
        mtx_cout.unlock();

        signal(hay_paquetes_cinta);
    }
}
