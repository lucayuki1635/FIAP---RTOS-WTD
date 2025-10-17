#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "esp_system.h"
#include "esp_task_wdt.h"
#include "esp_heap_caps.h"
#include <inttypes.h>

/* CONFIGURAÇÕES */
#define GEN_TASK_PRIO        6
#define RECV_TASK_PRIO       4
#define MONITOR_TASK_PRIO    5

#define GEN_STACK_WORDS      2048
#define RECV_STACK_WORDS     3072
#define MONITOR_STACK_WORDS  2048

#define QUEUE_LEN            10
#define QUEUE_ITEM_SIZE      sizeof(int)

#define QUEUE_RX_TMO_MS      1000
#define MONITOR_PERIOD_MS    2000
#define MAX_TIMEOUTS         5

/* Handles globais */
static QueueHandle_t g_queue = NULL;
static TaskHandle_t g_task_gen = NULL;
static TaskHandle_t g_task_recv = NULL;

/* Heartbeats para monitoramento */
static volatile uint32_t gen_heartbeat = 0;
static volatile uint32_t recv_heartbeat = 0;

/* Falhas controladas (aleatórias) */
static int gen_counter = 0;
static int gen_next_fault_at = 0;
static int gen_fault_duration = 0;
static int recv_counter = 0;
static int recv_next_fault_at = 0;

/* Helpers */
static int rand_between(int a, int b) {
    // usa esp_random() se disponível; fallback para rand()
    uint32_t r = esp_random();
    return (int)(a + (r % (b - a + 1)));
}

/* Módulo de Geração de Dados (Producer) */
void task_gen(void *pv) {
    esp_task_wdt_add(NULL);

    int value = 0;
    gen_next_fault_at = rand_between(10, 20);
    gen_fault_duration = 0;

    for (;;) {
        gen_counter++;

        /* Se estivermos em um período de falha "simulada", não atualizamos heartbeat
           e imprimimos mensagens de falha para forçar o monitor a reagir. */
        if (gen_fault_duration > 0) {
            printf("{Luca - RM86791} [GEN] Simulated failure active. Não atualizando heartbeat (value=%d). duração restante=%d\n", value, gen_fault_duration);
            gen_fault_duration--;
            // não enviar valor, apenas aguarda (simula tarefa travada/sem saída)
            // ainda chamamos vTaskDelay para não travar CPU
            vTaskDelay(pdMS_TO_TICKS(200));
            value++;
            continue;
        }

        /* Quando atingirmos o contador para falha, setamos uma falha simulada */
        if (gen_counter >= gen_next_fault_at) {
            // escolher tipo de falha: 0 = burst drop, 1 = hang (sem heartbeat por algumas iterações)
            int fault_type = rand_between(0, 1);
            if (fault_type == 0) {
                // burst drop: descarta intenções de envio por algumas iterações
                gen_fault_duration = rand_between(3, 6);
                printf("{Luca - RM86791} [GEN] Simulated fault: burst drop por %d iterações\n", gen_fault_duration);
            } else {
                // hang: não atualiza heartbeat por mais tempo para forçar monitor a reiniciar
                gen_fault_duration = rand_between(5, 8);
                printf("{Luca - RM86791} [GEN] Simulated fault: hang (sem heartbeat) por %d iterações\n", gen_fault_duration);
            }
            gen_counter = 0;
            gen_next_fault_at = rand_between(10, 20);
            // seguir para a próxima iteração (esta não enviará)
            vTaskDelay(pdMS_TO_TICKS(200));
            value++;
            continue;
        }

        /* comportamento normal: tenta enviar para fila */
        if (xQueueSend(g_queue, &value, 0) != pdTRUE) {
            printf("{Luca - RM86791} [GEN] Fila cheia, valor descartado: %d\n", value);
        } else {
            gen_heartbeat = xTaskGetTickCount();
            printf("{Luca - RM86791} [GEN] Valor gerado: %d\n", value);
        }

        /* Relatório de watermark de pilha */
        UBaseType_t watermark = uxTaskGetStackHighWaterMark(NULL);
        if (watermark < 100) {
            printf("{Luca - RM86791} [GEN] Atenção: pouca memória de pilha restante (%u words)\n", (unsigned int)watermark);
        }

        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(200));
        value++;
    }
}

/* Módulo de Recepção de Dados (Consumer) */
void task_recv(void *pv) {
    esp_task_wdt_add(NULL);
    int timeouts = 0;

    recv_next_fault_at = rand_between(10, 20);
    recv_counter = 0;

    for (;;) {
        recv_counter++;

        /* Possível gatilho de falha simulada */
        if (recv_counter >= recv_next_fault_at) {
            int fault = rand_between(0, 2);
            if (fault == 0) {
                /* Simula falha de malloc: não aloca e imprime erro */
                printf("{Luca - RM86791} [RECV] Simulated malloc failure. Forçando caminho de erro.\n");
                // não alocar, causar comportamento como se malloc retornasse NULL e encerrar/recuperar
                timeouts = MAX_TIMEOUTS; // forçar fechamento / recuperação do monitor
                recv_counter = 0;
                recv_next_fault_at = rand_between(10, 20);
                vTaskDelay(pdMS_TO_TICKS(100)); // pequena pausa para ver a mensagem
                continue;
            } else if (fault == 1) {
                /* Simula atraso prolongado (faz com que xQueueReceive dê timeout repetidamente) */
                printf("{Luca - RM86791} [RECV] Simulated long processing delay (vai causar timeouts)\n");
                vTaskDelay(pdMS_TO_TICKS(QUEUE_RX_TMO_MS * 3));
                recv_counter = 0;
                recv_next_fault_at = rand_between(10, 20);
                continue;
            } else {
                /* Simula alocação muito grande para reduzir heap e forçar mensagens de memória */
                size_t big = 40 * 1024; // 40 KB
                void *p = malloc(big);
                if (p) {
                    printf("{Luca - RM86791} [RECV] Simulated big allocation (%u bytes) para gerar pressão de heap\n", (unsigned int)big);
                    vTaskDelay(pdMS_TO_TICKS(200)); // mantem por um instante
                    free(p);
                } else {
                    printf("{Luca - RM86791} [RECV] Simulated big allocation falhou (malloc retornou NULL)\n");
                }
                recv_counter = 0;
                recv_next_fault_at = rand_between(10, 20);
                continue;
            }
        }

        /* fluxo normal: aloca buffer para receber valor */
        int *recv_value = (int *)malloc(sizeof(int));
        if (!recv_value) {
            printf("{Luca - RM86791} [RECV] Crítico: malloc retornou NULL. Encerrando tarefa.\n");
            vTaskDelete(NULL);
            return;
        }

        TickType_t tmo = pdMS_TO_TICKS(QUEUE_RX_TMO_MS);
        if (tmo == 0) tmo = 1;

        if (xQueueReceive(g_queue, recv_value, tmo) == pdTRUE) {
            timeouts = 0;
            recv_heartbeat = xTaskGetTickCount();
            printf("{Luca - RM86791} [RECV] Valor recebido e transmitido: %d\n", *recv_value);
        } else {
            timeouts++;
            printf("{Luca - RM86791} [RECV] Timeout na fila (%d)\n", timeouts);

            if (timeouts == 2) {
                printf("{Luca - RM86791} [RECV] Aviso: atrasos detectados\n");
            } else if (timeouts == 4) {
                printf("{Luca - RM86791} [RECV] Recuperação: resetando fila\n");
                xQueueReset(g_queue);
            } else if (timeouts >= MAX_TIMEOUTS) {
                printf("{Luca - RM86791} [RECV] Falha persistente. Encerrando tarefa para monitor.\n");
                free(recv_value);
                break;
            }
        }

        /* Checagem de heap para imprimir avisos */
        size_t free_heap = xPortGetFreeHeapSize();
        size_t min_heap  = xPortGetMinimumEverFreeHeapSize();
        if (free_heap < 20 * 1024) {
            printf("{Luca - RM86791} [RECV] Atenção: pouca memória livre (%u bytes, mínimo histórico %u)\n", (unsigned int)free_heap, (unsigned int)min_heap);
        }

        free(recv_value);
        esp_task_wdt_reset();
        vTaskDelay(pdMS_TO_TICKS(100));
    }

    printf("{Luca - RM86791} [RECV] Tarefa finalizada para permitir que o monitor a recrie.\n");
    vTaskDelete(NULL);
}

/* Módulo de Supervisão (Monitor) */
void task_monitor(void *pv) {
    int recv_restart_count = 0;
    int gen_restart_count = 0;

    for (;;) {
        vTaskDelay(pdMS_TO_TICKS(MONITOR_PERIOD_MS));
        TickType_t now = xTaskGetTickCount();

        /* Monitor do gerador */
        if (now - gen_heartbeat > pdMS_TO_TICKS(2 * MONITOR_PERIOD_MS)) {
            printf("{Luca - RM86791} [MONITOR] Geração inativa ou sem heartbeat detectado. Reiniciando tarefa geradora...\n");
            if (g_task_gen) {
                vTaskDelete(g_task_gen);
                g_task_gen = NULL;
            }
            xTaskCreatePinnedToCore(task_gen, "task_gen", GEN_STACK_WORDS, NULL, GEN_TASK_PRIO, &g_task_gen, 1);
            gen_heartbeat = xTaskGetTickCount();
            gen_restart_count++;
            if (gen_restart_count >= 3) {
                printf("{Luca - RM86791} [MONITOR] Multiplas reinicializações do gerador. Verificar causa raiz.\n");
            }
        }

        /* Monitor do receptor */
        if (g_task_recv == NULL || (now - recv_heartbeat > pdMS_TO_TICKS(5 * MONITOR_PERIOD_MS))) {
            printf("{Luca - RM86791} [MONITOR] Recepção inativa. Recriando tarefa de recepção...\n");
            if (g_task_recv) {
                vTaskDelete(g_task_recv);
                g_task_recv = NULL;
            }
            xTaskCreatePinnedToCore(task_recv, "task_recv", RECV_STACK_WORDS, NULL, RECV_TASK_PRIO, &g_task_recv, 1);

            recv_restart_count++;
            if (recv_restart_count >= 3) {
                size_t free_heap = xPortGetFreeHeapSize();
                if (free_heap < 16 * 1024) {
                    printf("{Luca - RM86791} [MONITOR] Memória crítica (%u bytes). Reiniciando sistema.\n", (unsigned int)free_heap);
                    esp_restart();
                }
            }
            recv_heartbeat = xTaskGetTickCount();
        }

        size_t free = xPortGetFreeHeapSize();
        size_t min  = xPortGetMinimumEverFreeHeapSize();
        printf("{Luca - RM86791} [MONITOR] Status: gen_heartbeat=%u recv_heartbeat=%u free_heap=%u min_heap=%u\n",
               (unsigned int)gen_heartbeat, (unsigned int)recv_heartbeat, (unsigned int)free, (unsigned int)min);

        if (min < 8 * 1024) {
            printf("{Luca - RM86791} [MONITOR] Memória mínima histórica muito baixa. Reiniciando sistema...\n");
            esp_restart();
        }
    }
}

/* app_main: cria fila e tarefas */
void app_main(void) {
    printf("{Luca - RM86791} Iniciando sistema multitarefa com falhas controladas (test)\n");

    g_queue = xQueueCreate(QUEUE_LEN, QUEUE_ITEM_SIZE);
    if (!g_queue) {
        printf("{Luca - RM86791} Falha ao criar fila. Reiniciando sistema...\n");
        esp_restart();
    }

    /* cria tarefas */
    xTaskCreatePinnedToCore(task_gen, "task_gen", GEN_STACK_WORDS, NULL, GEN_TASK_PRIO, &g_task_gen, 1);
    xTaskCreatePinnedToCore(task_recv, "task_recv", RECV_STACK_WORDS, NULL, RECV_TASK_PRIO, &g_task_recv, 1);
    xTaskCreatePinnedToCore(task_monitor, "task_monitor", MONITOR_STACK_WORDS, NULL, MONITOR_TASK_PRIO, NULL, 1);

    printf("{Luca - RM86791} Todas as tarefas foram criadas com sucesso\n");
}
