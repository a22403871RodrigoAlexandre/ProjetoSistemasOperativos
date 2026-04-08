#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <sys/errno.h>
#include <stdlib.h>
#include <pthread.h>
#include "scheduler.h"
#include "virtmem.h"
#include "msg.h"
#include "queue.h"

// Garantir que TICKS_MS está definido
#ifndef TICKS_MS
#define TICKS_MS 10
#endif

// ============================================================================
// VARIÁVEIS GLOBAIS PARTILHADAS
// ============================================================================
static volatile sig_atomic_t keep_running = 1;

// Filas partilhadas
queue_t command_queue = {.head = NULL, .tail = NULL};
queue_t ready_queue   = {.head = NULL, .tail = NULL};
queue_t blocked_queue = {.head = NULL, .tail = NULL};

// Gestão de memória partilhada
frame_table_t *frame_table = NULL;
swap_hash_t swap = {.last_swap_time_ms = 0, .num_swapped = 0, .pages = NULL};

// Tempo do simulador
uint32_t current_time_ms = 0;

// Socket do servidor
int server_fd = -1;

// Variáveis globais para configuração (acessadas pelas threads)
int num_cpus = 2;
int min_pages_threshold = 4;

// ============================================================================
// MUTEXES E VARIÁVEIS DE CONDIÇÃO
// ============================================================================
pthread_mutex_t command_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t ready_queue_mutex   = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t blocked_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t time_mutex          = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t memory_mutex        = PTHREAD_MUTEX_INITIALIZER;

// Variável de condição para CPUs
pthread_cond_t ready_queue_cond = PTHREAD_COND_INITIALIZER;

// ============================================================================
// ESTRUTURA PARA DADOS DA THREAD CPU
// ============================================================================
typedef struct {
    int cpu_id;
    pcb_t *current_pcb;
} cpu_worker_data_t;

// ============================================================================
// SIGNAL HANDLER
// ============================================================================
void handle_signal(int sig) {
    printf("\n[Signal] Caught signal %d – stopping scheduler...\n", sig);
    keep_running = 0;

    // Acordar CPUs possivelmente bloqueados em pthread_cond_wait
    pthread_cond_broadcast(&ready_queue_cond);
}

// ============================================================================
// THREAD 1: COMMAND WORKER
// ============================================================================
void *command_worker_thread(void *arg) {
    printf("[Command Worker] Thread iniciada\n");

    while (keep_running) {
        pthread_mutex_lock(&time_mutex);
        uint32_t local_time = current_time_ms;
        pthread_mutex_unlock(&time_mutex);

        pthread_mutex_lock(&command_queue_mutex);
        pthread_mutex_lock(&blocked_queue_mutex);
        pthread_mutex_lock(&ready_queue_mutex);
        pthread_mutex_lock(&memory_mutex);

        check_new_commands(&command_queue, &blocked_queue, &ready_queue,
                           server_fd, local_time, frame_table, &swap);

        pthread_mutex_unlock(&memory_mutex);
        pthread_mutex_unlock(&ready_queue_mutex);
        pthread_mutex_unlock(&blocked_queue_mutex);
        pthread_mutex_unlock(&command_queue_mutex);

        pthread_cond_broadcast(&ready_queue_cond);
        usleep(TICKS_MS * 500);
    }

    printf("[Command Worker] Thread terminada\n");
    return NULL;
}

// ============================================================================
// THREAD 2: BLOCKED WORKER
// ============================================================================
void *blocked_worker_thread(void *arg) {
    printf("[Blocked Worker] Thread iniciada\n");

    while (keep_running) {
        pthread_mutex_lock(&time_mutex);
        uint32_t local_time = current_time_ms;
        pthread_mutex_unlock(&time_mutex);

        pthread_mutex_lock(&blocked_queue_mutex);
        pthread_mutex_lock(&command_queue_mutex);

        check_blocked_queue(&blocked_queue, &command_queue, local_time);

        pthread_mutex_unlock(&command_queue_mutex);
        pthread_mutex_unlock(&blocked_queue_mutex);

        usleep(TICKS_MS * 500);
    }

    printf("[Blocked Worker] Thread terminada\n");
    return NULL;
}

// ============================================================================
// THREAD 3: CPU WORKER
// ============================================================================
void *cpu_worker_thread(void *arg) {
    cpu_worker_data_t *data = (cpu_worker_data_t *)arg;
    int cpu_id = data->cpu_id;
    pcb_t *cpu_pcb = NULL;

    printf("[CPU %d] Worker thread iniciada\n", cpu_id);

    while (keep_running) {

        // Esperar por processos prontos
        pthread_mutex_lock(&ready_queue_mutex);
        while (ready_queue.head == NULL && keep_running) {
            pthread_cond_wait(&ready_queue_cond, &ready_queue_mutex);
        }
        pthread_mutex_unlock(&ready_queue_mutex);

        if (!keep_running)
            break;

        pthread_mutex_lock(&time_mutex);
        uint32_t local_time = current_time_ms;
        pthread_mutex_unlock(&time_mutex);

        // Scheduler decide qual processo corre
        pthread_mutex_lock(&ready_queue_mutex);
        pthread_mutex_lock(&command_queue_mutex);

        int status = scheduler(local_time, &ready_queue, &command_queue, &cpu_pcb);

        pthread_mutex_unlock(&command_queue_mutex);
        pthread_mutex_unlock(&ready_queue_mutex);

        if (status <= 0 || cpu_pcb == NULL) {
            usleep(1000);
            continue;
        }

        // Preparar lista de páginas para mostrar
        char pages_str[256] = "[";
        for (uint32_t i = 0; i < cpu_pcb->requested_pages.count; i++) {
            char page_info[32];
            int vfn = cpu_pcb->requested_pages.ids[i];
            if (vfn < 0) {
                snprintf(page_info, sizeof(page_info), "%d", vfn); // negativo = write
            } else {
                snprintf(page_info, sizeof(page_info), "%d", vfn);
            }
            strcat(pages_str, page_info);
            if (i < cpu_pcb->requested_pages.count - 1) {
                strcat(pages_str, ",");
            }
        }
        strcat(pages_str, "]");

        printf("\n[CPU %d] START PID=%d t=%dms burst=%dms pages=%s\n",
               cpu_id, cpu_pcb->pid, local_time, cpu_pcb->time_ms, pages_str);

        // ==== PROCESSAR TODAS AS PÁGINAS PEDIDAS ====
        // Isto acontece no INÍCIO do burst
        pthread_mutex_lock(&memory_mutex);

        for (uint32_t i = 0; i < cpu_pcb->requested_pages.count; i++) {
            int vfn = cpu_pcb->requested_pages.ids[i];
            int is_dirty = 0;

            if (vfn < 0) {
                is_dirty = 1;
                vfn = -vfn;
            }

            // Fazer eviction se necessário
            page_eviction(frame_table, &swap, min_pages_threshold);

            // Requisitar a página (virtmem.c vai imprimir as mensagens de alocação)
            pte_t *vp = page_request(cpu_pcb, frame_table, &swap, vfn, local_time);

            if (!vp) {
                printf("[CPU %d] ERRO: Falhou alocação página %d para processo %d\n",
                       cpu_id, vfn, cpu_pcb->pid);
                continue;
            }


            // Atualizar metadados da página
            vp->referenced = 1;
            vp->present = 1;
            vp->last_accessed = local_time;
            vp->dirty = is_dirty ? 1 : vp->dirty;
        }

        pthread_mutex_unlock(&memory_mutex);

        // ==== SIMULAR EXECUÇÃO DO BURST ====
        // Marcar início do time slice
        pthread_mutex_lock(&time_mutex);
        uint32_t slice_start = current_time_ms;
        pthread_mutex_unlock(&time_mutex);

        cpu_pcb->slice_start_ms = slice_start;

        // Executar durante o tempo do burst ou até TIME_SLICE
        uint32_t time_to_execute = cpu_pcb->time_ms - cpu_pcb->ellapsed_time_ms;
        uint32_t slice_duration = (time_to_execute < TIME_SLICE_MS) ? time_to_execute : TIME_SLICE_MS;

        // Simular execução tick por tick (sem prints excessivos)
        uint32_t executed = 0;
        while (executed < slice_duration && keep_running) {
            usleep(TICKS_MS * 1000);  // Simula 1 tick
            executed += TICKS_MS;
            cpu_pcb->ellapsed_time_ms += TICKS_MS;

            // Se completou o burst, parar
            if (cpu_pcb->ellapsed_time_ms >= cpu_pcb->time_ms) {
                break;
            }
        }

        pthread_mutex_lock(&time_mutex);
        uint32_t time_now = current_time_ms;
        pthread_mutex_unlock(&time_mutex);

        // ==== DECISÃO: TERMINOU OU PREEMPÇÃO? ====
        if (cpu_pcb->ellapsed_time_ms >= cpu_pcb->time_ms) {
            // ✅ Processo terminou este burst
            printf("[CPU %d] END PID=%d (completed %dms)\n\n", cpu_id, cpu_pcb->pid, cpu_pcb->time_ms);

            // Enviar DONE para a aplicação
            msg_t done_msg = {
                .pid = cpu_pcb->pid,
                .request = PROCESS_REQUEST_DONE,
                .time_ms = time_now
            };

            if (write(cpu_pcb->sockfd, &done_msg, sizeof(msg_t)) != sizeof(msg_t)) {
                perror("[CPU Worker] write DONE");
            }

            // Mover para command_queue para aguardar próxima instrução
            pthread_mutex_lock(&command_queue_mutex);
            cpu_pcb->status = TASK_COMMAND;
            cpu_pcb->ellapsed_time_ms = 0;  // Reset para próximo burst
            enqueue_pcb(&command_queue, cpu_pcb);
            pthread_mutex_unlock(&command_queue_mutex);

            cpu_pcb = NULL;  // Libertar referência local

        } else {
            // ⏸️ Time slice expirou mas burst não terminou (preempção)
            printf("[CPU %d] PREEMPT PID=%d (%d/%dms done)\n\n",
                   cpu_id, cpu_pcb->pid, cpu_pcb->ellapsed_time_ms, cpu_pcb->time_ms);

            // Voltar para ready_queue
            pthread_mutex_lock(&ready_queue_mutex);
            cpu_pcb->status = TASK_RUNNING;
            enqueue_pcb(&ready_queue, cpu_pcb);
            pthread_mutex_unlock(&ready_queue_mutex);

            // Sinalizar outros CPUs que há trabalho
            pthread_cond_signal(&ready_queue_cond);
        }

    }

    printf("[CPU %d] Worker thread terminada\n", cpu_id);
    free(data);
    return NULL;
}

// ============================================================================
// THREAD 4: TIME KEEPER
// ============================================================================
void *time_keeper_thread(void *arg) {
    printf("[Time Keeper] Thread iniciada\n");

    while (keep_running) {
        usleep(TICKS_MS * 1000);
        pthread_mutex_lock(&time_mutex);
        current_time_ms += TICKS_MS;

        if (current_time_ms % 1000 == 0) {
            printf("[Time] Current time: %d s\n", current_time_ms / 1000);
        }
        pthread_mutex_unlock(&time_mutex);
    }

    printf("[Time Keeper] Thread terminada\n");
    return NULL;
}

// ============================================================================
// PARSE ARGUMENTOS
// ============================================================================
int parse_args(int argc, char *argv[], int *pages, int *frames,
               int *threshold, int *cpus) {

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--pages") && i + 1 < argc) {
            *pages = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "--frames") && i + 1 < argc) {
            *frames = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "--threshold") && i + 1 < argc) {
            *threshold = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "--cpus") && i + 1 < argc) {
            *cpus = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "--algo") && i + 1 < argc) {
            set_eviction_algo(argv[++i]);
        } else if (!strcmp(argv[i], "--help") == 0) {
            printf("Usage: %s [options]\n", argv[0]);
            printf("  --pages <num>      Number of virtual pages (default: 20)\n");
            printf("  --frames <num>     Number of physical frames (default: 30)\n");
            printf("  --threshold <num>  Min pages threshold (default: 4)\n");
            printf("  --cpus <num>       Number of CPUs (default: 2)\n");
            printf("  --algo <type>      Eviction algorithm: FIFO, CLOCK, LRU, RANDOM\n");
            return 1;
        }
    }
    return 0;
}

// ============================================================================
// MAIN
// ============================================================================
int main(int argc, char *argv[]) {

    int num_pages = 60;
    int num_frames = 90;
    int min_pages_threshold_local = 4;
    int num_cpus_local = 2;


    int res = parse_args(argc, argv, &num_pages, &num_frames,
                         &min_pages_threshold_local, &num_cpus_local);

    if (res > 0) {
        return EXIT_SUCCESS;
    }

    // Atualizar variáveis globais
    num_cpus = num_cpus_local;
    min_pages_threshold = min_pages_threshold_local;

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    printf("=================================================================\n");
    printf("OSSIM Scheduler Concorrente - Trabalho Prático 3\n");
    printf("=================================================================\n");
    printf("CPUs: %d | Pages: %d | Frames: %d | Threshold: %d | Algo: %s\n",
           num_cpus, num_pages, num_frames,
           min_pages_threshold, get_eviction_algo_str());
    printf("=================================================================\n\n");

    frame_table = create_frame_table(num_frames);
    if (!frame_table) {
        fprintf(stderr, "ERROR: Failed to create frame table\n");
        return EXIT_FAILURE;
    }

    server_fd = setup_server_socket(SOCKET_PATH);
    if (server_fd < 0) {
        fprintf(stderr, "ERROR: Failed to setup server socket\n");
        return EXIT_FAILURE;
    }

    printf("Server listening on %s...\n\n", SOCKET_PATH);

    // Criar threads
    pthread_t time_thread;
    pthread_t command_thread;
    pthread_t blocked_thread;
    pthread_t *cpu_threads = malloc(num_cpus * sizeof(pthread_t));

    if (!cpu_threads) {
        fprintf(stderr, "ERROR: Failed to allocate CPU threads\n");
        close(server_fd);
        return EXIT_FAILURE;
    }

    // Thread do tempo
    pthread_create(&time_thread, NULL, time_keeper_thread, NULL);

    // Thread de comandos
    pthread_create(&command_thread, NULL, command_worker_thread, NULL);

    // Thread de bloqueados
    pthread_create(&blocked_thread, NULL, blocked_worker_thread, NULL);

    // Threads dos CPUs
    for (int i = 0; i < num_cpus; i++) {
        cpu_worker_data_t *data = malloc(sizeof(cpu_worker_data_t));
        if (!data) {
            fprintf(stderr, "ERROR: Failed to allocate CPU worker data\n");
            continue;
        }
        data->cpu_id = i;
        data->current_pcb = NULL;
        pthread_create(&cpu_threads[i], NULL, cpu_worker_thread, data);
    }

    printf("[Main] All threads created. Simulation running...\n\n");

    // Aguardar término das threads
    pthread_join(time_thread, NULL);
    pthread_join(command_thread, NULL);
    pthread_join(blocked_thread, NULL);

    for (int i = 0; i < num_cpus; i++) {
        pthread_join(cpu_threads[i], NULL);
    }

    // Cleanup
    printf("\n[Main] Cleaning up...\n");

    close(server_fd);
    unlink(SOCKET_PATH);
    free(cpu_threads);

    // Destruir mutexes e condition variables
    pthread_mutex_destroy(&command_queue_mutex);
    pthread_mutex_destroy(&ready_queue_mutex);
    pthread_mutex_destroy(&blocked_queue_mutex);
    pthread_mutex_destroy(&time_mutex);
    pthread_mutex_destroy(&memory_mutex);
    pthread_cond_destroy(&ready_queue_cond);

    printf("[Scheduler] Shutdown complete.\n");
    return EXIT_SUCCESS;
}