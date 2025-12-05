#define _GNU_SOURCE
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>

#define MAX_USER_COUNT 256
#define MESSAGE_MAX_SIZE 256
#define BLOCK_SIZE 276
#define QUEUE_LENGTH 32
#define QUEUE_SIZE 8832

typedef struct {
    pid_t user_pids[MAX_USER_COUNT];
    int active_users;
    char message_queue[QUEUE_SIZE];
    int queue_index;
    int semaphore_id;
} ChatInfo;

#define SIGNAL_REQUEST SIGRTMIN
#define SIGNAL_RESPONSE SIGRTMIN+1
#define SIGNAL_MESSAGE SIGRTMIN+2

typedef struct {
    ChatInfo* data;
    int user_index;
    int shared_memory_id;
    int semaphore_id;
    char buffer[256];
    char* input_line;
    char* line_pointer;
    size_t line_capacity;
} ChatContext;

ChatContext chat_context;
sigset_t empty_signal_set;
sigset_t normal_signal_set;

int lock_semaphore(ChatContext* ctx) {
    struct sembuf operation = {0, -1, 0};
    return semop(ctx->semaphore_id, &operation, 1);
}

int unlock_semaphore(ChatContext* ctx) {
    struct sembuf operation = {0, 1, 0};
    return semop(ctx->semaphore_id, &operation, 1);
}

int register_user(ChatContext* ctx) {
    lock_semaphore(ctx);
    
    if(ctx->data->active_users >= MAX_USER_COUNT) {
        unlock_semaphore(ctx);
        return -4;
    }
    
    for(int i = 0; i < MAX_USER_COUNT; i++) {
        if(ctx->data->user_pids[i] == 0) {
            ctx->data->user_pids[i] = getpid();
            ctx->user_index = i;
            ctx->data->active_users++;
            unlock_semaphore(ctx);
            return 0;
        }
    }
    
    unlock_semaphore(ctx);
    return -1;
}

int unregister_user(ChatContext* ctx) {
    if(ctx->user_index < 0) return 0;
    
    ctx->data->user_pids[ctx->user_index] = 0;
    ctx->data->active_users--;
    ctx->user_index = -1;
    
    return 0;
}

int remove_user(ChatContext* ctx, int process_id) {
    for(int i = 0; i < MAX_USER_COUNT; i++) {
        if(ctx->data->user_pids[i] == process_id) {
            ctx->data->user_pids[i] = 0;
            if(i == ctx->user_index) ctx->user_index = -1;
            ctx->data->active_users--;
            return 0;
        }
    }
    return 0;
}

int connect_to_chat(ChatContext* ctx, pid_t target_pid) {
    if(target_pid < 0) {
        ctx->shared_memory_id = shmget(IPC_PRIVATE, sizeof(ChatInfo), IPC_CREAT | 0666);
        ctx->data = (ChatInfo*)shmat(ctx->shared_memory_id, 0, 0);
        ctx->data->semaphore_id = semget(IPC_PRIVATE, 1, IPC_CREAT | 0666);
        struct sembuf sem_init = {0, 1, 0};
        semop(ctx->data->semaphore_id, &sem_init, 1);
        ctx->semaphore_id = ctx->data->semaphore_id;
        register_user(ctx);
        return 0;
    }
    
    sigqueue(target_pid, SIGNAL_REQUEST, (union sigval){0});
    
    siginfo_t response_info;
    sigset_t wait_set;
    sigaddset(&wait_set, SIGNAL_RESPONSE);
    sigwaitinfo(&wait_set, &response_info);
    
    ctx->shared_memory_id = response_info.si_value.sival_int;
    ctx->data = (ChatInfo*)shmat(ctx->shared_memory_id, 0, 0);
    ctx->semaphore_id = ctx->data->semaphore_id;
    
    register_user(ctx);
    return 0;
}

int queue_message(ChatContext* ctx, const char* text) {
    int idx = ctx->data->queue_index;
    ctx->data->queue_index = (ctx->data->queue_index + 1) % QUEUE_LENGTH;
    
    strncpy(ctx->data->message_queue + idx * BLOCK_SIZE, text, BLOCK_SIZE);
    return idx;
}

int send_signal_message(ChatContext* ctx, pid_t receiver_pid, int message_index, int verify_user) {
    if(verify_user) {
        int user_found = 0;
        for(int i = 0; i < MAX_USER_COUNT; i++) {
            if(ctx->data->user_pids[i] == receiver_pid) {
                user_found = 1;
                break;
            }
        }
        
        if(!user_found) {
            fprintf(stderr, "Invalid process ID\n");
            return 2;
        }
    }
    
    int result = sigqueue(receiver_pid, SIGNAL_MESSAGE, (union sigval){message_index});
    
    if(result < 0 && errno == ESRCH) {
        remove_user(ctx, receiver_pid);
    }
    
    return 0;
}

int process_tell_command(ChatContext* ctx) {
    int target_pid = 0;
    int scan_count = 0;
    
    if(sscanf(ctx->line_pointer, "%d %n", &target_pid, &scan_count) < 1) {
        fprintf(stderr, "Command format: /tell <pid> message\n");
        return 1;
    }
    
    ctx->line_pointer += scan_count;
    
    char formatted_message[BLOCK_SIZE];
    snprintf(formatted_message, sizeof(formatted_message), 
             "[Private from %d]: %s\n", getpid(), ctx->line_pointer);
    
    lock_semaphore(ctx);
    int msg_index = queue_message(ctx, formatted_message);
    int status = send_signal_message(ctx, target_pid, msg_index, 1);
    unlock_semaphore(ctx);
    
    return status;
}

int broadcast_message(ChatContext* ctx) {
    char formatted_message[BLOCK_SIZE];
    snprintf(formatted_message, sizeof(formatted_message), 
             "%d: %s\n", getpid(), ctx->line_pointer);
    
    lock_semaphore(ctx);
    int message_index = queue_message(ctx, formatted_message);
    int operation_status = 0;
    
    for(int i = 0; i < MAX_USER_COUNT; i++) {
        if(i == ctx->user_index) continue;
        if(ctx->data->user_pids[i] == 0) continue;
        
        operation_status = send_signal_message(ctx, ctx->data->user_pids[i], message_index, 0);
        if(operation_status < 0) {
            break;
        }
    }
    
    unlock_semaphore(ctx);
    return operation_status;
}

int process_input(ChatContext* ctx) {
    int chars_read = getline(&ctx->input_line, &ctx->line_capacity, stdin);
    if(chars_read < 0) {
        return -2;
    }
    
    ctx->line_pointer = ctx->input_line;
    
    if(ctx->input_line[0] == '/') {
        int scan_result = 0;
        sscanf(ctx->line_pointer, "%255s %n", ctx->buffer, &scan_result);
        ctx->line_pointer += scan_result;
        
        if(strcmp(ctx->buffer, "/bye") == 0) {
            return -3;
        } else if(strcmp(ctx->buffer, "/tell") == 0) {
            return process_tell_command(ctx);
        } else if(strcmp(ctx->buffer, "/say") == 0) {
            return broadcast_message(ctx);
        } else if(strcmp(ctx->buffer, "/me") == 0) {
            printf("[Current user - PID: %d, Index: %d]\n", getpid(), ctx->user_index);
            return 0;
        } else {
            printf("Unrecognized command\n");
            return 0;
        }
    }
    
    return broadcast_message(ctx);
}

int cleanup_chat(ChatContext* ctx) {
    free(ctx->input_line);
    ctx->input_line = NULL;
    
    if(!ctx->data) {
        return 0;
    }
    
    lock_semaphore(ctx);
    int remaining_users = ctx->data->active_users;
    unregister_user(ctx);
    shmdt(ctx->data);
    ctx->data = NULL;
    unlock_semaphore(ctx);
    
    if(remaining_users == 1) {
        shmctl(ctx->shared_memory_id, IPC_RMID, NULL);
        semctl(ctx->semaphore_id, 1, IPC_RMID);
    }
    
    ctx->shared_memory_id = -1;
    ctx->semaphore_id = -1;
    
    return 0;
}

void handle_join_request(int signal_number, siginfo_t* signal_info, void* context) {
    if(signal_number == SIGNAL_RESPONSE) {
        return;
    }
    
    pid_t sender_pid = signal_info->si_pid;
    sigqueue(sender_pid, SIGNAL_RESPONSE, (union sigval){chat_context.shared_memory_id});
}

void handle_interrupt_signal(int signal_number) {
    if(signal_number == SIGINT) {
        cleanup_chat(&chat_context);
    }
    
    _exit(1);
}

void handle_incoming_message(int signal_number, siginfo_t* signal_info, void* context) {
    if(signal_number == SIGNAL_MESSAGE) {
        const char* message_text = chat_context.data->message_queue + 
                                  signal_info->si_value.sival_int * BLOCK_SIZE;
        size_t message_length = strlen(message_text);
        write(1, message_text, message_length);
    }
}

void setup_signal_handlers() {
    sigemptyset(&empty_signal_set);
    normal_signal_set = empty_signal_set;
    sigaddset(&normal_signal_set, SIGINT);
    
    struct sigaction signal_action;
    signal_action.sa_mask = empty_signal_set;
    signal_action.sa_flags = SA_SIGINFO | SA_RESTART;
    signal_action.sa_sigaction = handle_join_request;
    sigaction(SIGNAL_REQUEST, &signal_action, NULL);
    sigaction(SIGNAL_RESPONSE, &signal_action, NULL);
    
    signal_action.sa_sigaction = handle_incoming_message;
    sigaction(SIGNAL_MESSAGE, &signal_action, NULL);
    
    signal_action.sa_mask = normal_signal_set;
    signal_action.sa_flags = SA_RESTART;
    signal_action.sa_handler = handle_interrupt_signal;
    sigaction(SIGINT, &signal_action, NULL);
}

int main(int argument_count, const char* argument_values[]) {
    chat_context.data = NULL;
    chat_context.user_index = -1;
    chat_context.shared_memory_id = -1;
    chat_context.semaphore_id = -1;
    chat_context.input_line = NULL;
    chat_context.line_pointer = NULL;
    chat_context.line_capacity = 0;
    
    setup_signal_handlers();
    
    pid_t connection_target = -1;
    if(argument_count > 1) {
        sscanf(argument_values[1], "%d", &connection_target);
    }
    
    printf("Process ID: %d\n", getpid());
    
    if(connect_to_chat(&chat_context, connection_target) < 0) {
        fprintf(stderr, "Chat connection failed\n");
        return EXIT_FAILURE;
    }
    
    while(1) {
        if(process_input(&chat_context) < 0) {
            break;
        }
    }
    
    cleanup_chat(&chat_context);
    return 0;
}