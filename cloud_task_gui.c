// gcc os_project.c -o engine -lraylib -lpthread -lm -ldl -lrt -lX11
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <math.h>
#include "raylib.h"

#define WIN_W   900
#define WIN_H   620
#define PAD      20
#define ROW      44
#define BTN_H    36
#define BTN_W   140

#define TASK_COMPUTE      0
#define TASK_IO           1
#define TASK_TYPE_COUNT   2

#define STATUS_PENDING    0
#define STATUS_RUNNING    1
#define STATUS_DONE       2
#define STATUS_TIMEOUT    3   

#define PRIORITY_LOW      0   
#define PRIORITY_MED      1
#define PRIORITY_HIGH     2

static const char *TYPE_LABEL[] = { "COMPUTE", "IO" };
static const char *PRI_LABEL[]  = { "LOW", "MED", "HIGH" };

#define MAX_QUEUE_SIZE   64
#define MAX_TOTAL_TASKS 128
#define MAX_WORKERS      16
#define MAX_OUT_LINES    32
#define MAX_LOG_LINES   512

#define C_BG      CLITERAL(Color){ 18,  18,  28, 255}
#define C_PANEL   CLITERAL(Color){ 30,  30,  46, 255}
#define C_BORDER  CLITERAL(Color){ 60,  60,  90, 255}
#define C_ACCENT  CLITERAL(Color){ 94, 129, 244, 255}
#define C_GREEN   CLITERAL(Color){ 80, 200, 120, 255}
#define C_ORANGE  CLITERAL(Color){240, 160,  50, 255}
#define C_RED     CLITERAL(Color){220,  80,  80, 255}
#define C_YELLOW  CLITERAL(Color){240, 220,  60, 255}
#define C_PURPLE  CLITERAL(Color){180, 100, 255, 255}
#define C_TEXT    CLITERAL(Color){220, 220, 235, 255}
#define C_DIM     CLITERAL(Color){120, 120, 150, 255}

typedef struct {
    float num_a, num_b;
    char  op;
    char  src_file[256];
    char  dest_file[256];
    int   type;
    int   priority;      
    int   exec_time_ms;  
    int   timeout_ms;    
} TaskInput;

typedef struct {
    char lines[MAX_OUT_LINES][512];
    int  count;
} TaskOutput;

typedef struct {
    int        id;
    int        client_id;
    int        type;
    int        priority;
    int        status;
    int        exec_time_ms;
    int        timeout_ms;
    double     start_ms;    
    double     end_ms;
    int        actual_ms;
    TaskInput  in;
    TaskOutput out;
} Task;

typedef struct {
    Task            tasks[MAX_QUEUE_SIZE];
    int             count;
    pthread_mutex_t lock;
    sem_t           items;
    sem_t           spaces;
} TaskQueue;

int NUM_WORKERS, NUM_CLIENTS, TASKS_PER_CLIENT, MAX_EXEC_SLOTS;
int GLOBAL_TIMEOUT_MS = 800;

int    total_tasks;
int    next_task_id    = 1;
int    completed_tasks = 0;   
int    timeout_tasks   = 0;   
double total_exec_ms   = 0.0;
double engine_start_ms = 0.0;
double engine_end_ms   = 0.0;

TaskQueue queue;
sem_t     exec_slots;           

pthread_mutex_t stats_lock;
pthread_mutex_t id_lock;
pthread_mutex_t finished_lock;
pthread_mutex_t order_lock;
pthread_mutex_t log_lock;
pthread_mutex_t scale_lock;    

Task finished_tasks[MAX_TOTAL_TASKS];
int  finished_count = 0;

int target_workers      = 0;   
int num_worker_handles  = 0;   

pthread_t  worker_handles[MAX_WORKERS];
pthread_t  monitor_handle;      
pthread_t *g_clients = NULL;

volatile int g_shutdown = 0;  

int       selected_types[TASK_TYPE_COUNT];
int       selected_count = 0;
TaskInput all_inputs[MAX_TOTAL_TASKS];
int       ordered_task_counter = 0;

char log_lines[MAX_LOG_LINES][164];
int  log_count  = 0;
int  log_scroll = 0;

static double get_time_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1.0e6;
}

static int sem_timedwait_ms(sem_t *sem, int ms) {
    int waited = 0;
    while (waited < ms) {
        if (sem_trywait(sem) == 0) return 0;
        usleep(5000);   
        waited += 5;
    }
    errno = ETIMEDOUT;
    return -1;
}

void log_push(const char *msg) {
    pthread_mutex_lock(&log_lock);
    if (log_count < MAX_LOG_LINES) {
        strncpy(log_lines[log_count], msg, 163);
        log_lines[log_count][163] = '\0';
        log_count++;
        if (log_count > 21) log_scroll = log_count - 21;
    }
    pthread_mutex_unlock(&log_lock);
}

static void tlog(TaskOutput *o, const char *s) {
    if (o->count < MAX_OUT_LINES) {
        strncpy(o->lines[o->count], s, 511);
        o->lines[o->count][511] = '\0';
        o->count++;
    }
}

static int assign_task_id(void) {
    int id;
    pthread_mutex_lock(&id_lock);
    id = next_task_id++;
    pthread_mutex_unlock(&id_lock);
    return id;
}

static void queue_init(TaskQueue *q) {
    q->count = 0;
    pthread_mutex_init(&q->lock, NULL);
    sem_init(&q->items,  0, 0);
    sem_init(&q->spaces, 0, MAX_QUEUE_SIZE);
}

static void queue_push(TaskQueue *q, Task t) {
    sem_wait(&q->spaces);           
    pthread_mutex_lock(&q->lock);
    q->tasks[q->count++] = t;
    pthread_mutex_unlock(&q->lock);
    sem_post(&q->items);          
}

static Task queue_pop_priority(TaskQueue *q) {
    Task dummy;
    memset(&dummy, 0, sizeof(dummy));
    dummy.id = -1;  

    while (sem_timedwait_ms(&q->items, 200) != 0) {
        if (g_shutdown) return dummy;
    }

    pthread_mutex_lock(&q->lock);

    if (q->count == 0) {            
        pthread_mutex_unlock(&q->lock);
        sem_post(&q->spaces);
        return dummy;
    }

    int best = 0, i;
    for (i = 1; i < q->count; i++) {
        if (q->tasks[i].priority > q->tasks[best].priority)
            best = i;
    }
    Task t = q->tasks[best];

    for (i = best; i < q->count - 1; i++)
        q->tasks[i] = q->tasks[i + 1];
    q->count--;

    pthread_mutex_unlock(&q->lock);
    sem_post(&q->spaces);           
    return t;
}


static void run_compute(Task *t) {
    char  buf[256];
    float a = t->in.num_a, b = t->in.num_b;
    char  op = t->in.op;
    float result = 0.0f;
    int   ok = 1;

    snprintf(buf, sizeof(buf), "  Expr    : %.2f %c %.2f", a, op, b);
    tlog(&t->out, buf);

    if      (op == '+') result = a + b;
    else if (op == '-') result = a - b;
    else if (op == '*') result = a * b;
    else if (op == '/') {
        if (b == 0.0f) { tlog(&t->out, "  Error   : Division by zero"); ok = 0; }
        else           result = a / b;
    } else {
        tlog(&t->out, "  Error   : Unknown operator");
        ok = 0;
    }
    if (ok) {
        snprintf(buf, sizeof(buf), "  Result  : %.4f", result);
        tlog(&t->out, buf);
    }
}

static void run_io(Task *t) {
    char  buf[512];
    FILE *src, *dst;
    long  bytes = 0;
    int   ch;

    snprintf(buf, sizeof(buf), "  Source  : %s", t->in.src_file);  tlog(&t->out, buf);
    snprintf(buf, sizeof(buf), "  Dest    : %s", t->in.dest_file); tlog(&t->out, buf);

    src = fopen(t->in.src_file, "r");
    if (!src) {
        snprintf(buf, sizeof(buf), "  Error   : Cannot open '%s'", t->in.src_file);
        tlog(&t->out, buf); return;
    }
    dst = fopen(t->in.dest_file, "w");
    if (!dst) {
        snprintf(buf, sizeof(buf), "  Error   : Cannot create '%s'", t->in.dest_file);
        tlog(&t->out, buf); fclose(src); return;
    }
    while ((ch = fgetc(src)) != EOF) { fputc(ch, dst); bytes++; }
    fclose(src); fclose(dst);

    snprintf(buf, sizeof(buf), "  Bytes   : %ld", bytes); tlog(&t->out, buf);
    tlog(&t->out, "  Status  : SUCCESS");
}

static void *monitoring_thread(void *arg) {
    (void)arg;
    char msg[164];

    while (!g_shutdown) {
        usleep(1000000);   
        if (g_shutdown) break;

        pthread_mutex_lock(&queue.lock);
        int qd = queue.count;
        pthread_mutex_unlock(&queue.lock);

        pthread_mutex_lock(&scale_lock);
        int tw = target_workers;
        pthread_mutex_unlock(&scale_lock);

        pthread_mutex_lock(&stats_lock);
        int comp = completed_tasks;
        int tout = timeout_tasks;
        pthread_mutex_unlock(&stats_lock);

        snprintf(msg, sizeof(msg),
                 "[MON] Queue:%d | Workers:%d | Done:%d/%d | Timeout:%d",
                 qd, tw, comp, total_tasks, tout);
        log_push(msg);
    }
    return NULL;
}

static void *worker_thread(void *arg) {
    int  wid = *(int *)arg;
    char msg[164];
    free(arg);

    while (!g_shutdown) {

        pthread_mutex_lock(&scale_lock);
        int active = (wid <= target_workers);
        pthread_mutex_unlock(&scale_lock);

        if (!active) {
            usleep(100000);     
            continue;
        }

        Task t = queue_pop_priority(&queue);
        if (t.id < 0) {
            if (g_shutdown) break;
            continue;
        }

        sem_wait(&exec_slots);

        snprintf(msg, sizeof(msg),
                 "[W%d] ACQUIRED slot  → Task #%d [%s] PRI:%s sim:%dms",
                 wid, t.id, TYPE_LABEL[t.type], PRI_LABEL[t.priority],
                 t.exec_time_ms);
        log_push(msg);

        t.status   = STATUS_RUNNING;
        t.start_ms = get_time_ms() - engine_start_ms;

        if (t.exec_time_ms > t.timeout_ms) {
            usleep((long)t.timeout_ms * 1000);
            t.status = STATUS_TIMEOUT;

            char tb[128];
            snprintf(tb, sizeof(tb),
                     "  TIMEOUT : sim=%d ms exceeded limit=%d ms",
                     t.exec_time_ms, t.timeout_ms);
            tlog(&t.out, tb);

            snprintf(msg, sizeof(msg),
                     "[W%d] TIMEOUT       → Task #%d (limit=%d ms)",
                     wid, t.id, t.timeout_ms);
            log_push(msg);
        } else {
            usleep((long)t.exec_time_ms * 1000);
            if (t.type == TASK_COMPUTE) run_compute(&t);
            else                        run_io(&t);
            t.status = STATUS_DONE;

            snprintf(msg, sizeof(msg),
                     "[W%d] COMPLETED     → Task #%d (%s) in %d ms",
                     wid, t.id, TYPE_LABEL[t.type], t.exec_time_ms);
            log_push(msg);
        }

        t.end_ms    = get_time_ms() - engine_start_ms;
        t.actual_ms = (int)(t.end_ms - t.start_ms);

        sem_post(&exec_slots);
        snprintf(msg, sizeof(msg),
                 "[W%d] RELEASED slot  (exec_slots freed)", wid);
        log_push(msg);

        pthread_mutex_lock(&finished_lock);
        if (finished_count < MAX_TOTAL_TASKS)
            finished_tasks[finished_count++] = t;
        pthread_mutex_unlock(&finished_lock);

        pthread_mutex_lock(&stats_lock);
        completed_tasks++;
        if (t.status == STATUS_TIMEOUT) timeout_tasks++;
        total_exec_ms += t.actual_ms;
        pthread_mutex_unlock(&stats_lock);
    }

    snprintf(msg, sizeof(msg), "[W%d] Thread exiting (shutdown=%d)", wid, g_shutdown);
    log_push(msg);
    return NULL;
}

static void *client_thread(void *arg) {
    int  cid = *(int *)arg;
    char msg[164];
    int  i, idx;
    free(arg);

    for (i = 0; i < TASKS_PER_CLIENT; i++) {
        Task t;
        memset(&t, 0, sizeof(t));
        t.status    = STATUS_PENDING;
        t.out.count = 0;
        t.id        = assign_task_id();
        t.client_id = cid;

        pthread_mutex_lock(&order_lock);
        idx = ordered_task_counter++;
        pthread_mutex_unlock(&order_lock);

        t.type         = all_inputs[idx].type;
        t.priority     = all_inputs[idx].priority;
        t.exec_time_ms = all_inputs[idx].exec_time_ms;
        t.timeout_ms   = all_inputs[idx].timeout_ms;
        t.in           = all_inputs[idx];

        queue_push(&queue, t);

        snprintf(msg, sizeof(msg),
                 "[C%d] SUBMITTED Task #%d [%s] PRI:%s sim:%dms",
                 cid, t.id, TYPE_LABEL[t.type], PRI_LABEL[t.priority],
                 t.exec_time_ms);
        log_push(msg);

        usleep((80 + rand() % 120) * 1000);
    }
    return NULL;
}

static void sort_finished(void) {
    int  i, j;
    Task tmp;
    for (i = 0; i < finished_count - 1; i++)
        for (j = i + 1; j < finished_count; j++)
            if (finished_tasks[j].id < finished_tasks[i].id) {
                tmp = finished_tasks[i];
                finished_tasks[i] = finished_tasks[j];
                finished_tasks[j] = tmp;
            }
}

static void launch_threads(void) {
    int i;

    next_task_id         = 1;
    completed_tasks      = 0;
    timeout_tasks        = 0;
    total_exec_ms        = 0.0;
    finished_count       = 0;
    ordered_task_counter = 0;
    log_count            = 0;
    log_scroll           = 0;
    g_shutdown           = 0;
    num_worker_handles   = 0;
    engine_start_ms      = get_time_ms();
    engine_end_ms        = 0.0;

    queue_init(&queue);
    sem_init(&exec_slots, 0, MAX_EXEC_SLOTS);
    pthread_mutex_init(&stats_lock,    NULL);
    pthread_mutex_init(&id_lock,       NULL);
    pthread_mutex_init(&finished_lock, NULL);
    pthread_mutex_init(&order_lock,    NULL);
    pthread_mutex_init(&log_lock,      NULL);
    pthread_mutex_init(&scale_lock,    NULL);

    target_workers = NUM_WORKERS;
    for (i = 0; i < NUM_WORKERS; i++) {
        int *id = malloc(sizeof(int));
        *id = i + 1;
        pthread_create(&worker_handles[num_worker_handles++],
                       NULL, worker_thread, id);
    }

    pthread_create(&monitor_handle, NULL, monitoring_thread, NULL);

    g_clients = malloc(NUM_CLIENTS * sizeof(pthread_t));
    for (i = 0; i < NUM_CLIENTS; i++) {
        int *id = malloc(sizeof(int));
        *id = i + 1;
        pthread_create(&g_clients[i], NULL, client_thread, id);
    }

    char msg[164];
    snprintf(msg, sizeof(msg),
             "Engine v5.0 — %d workers | %d clients | %d tasks | "
             "%d exec slots | timeout=%d ms",
             NUM_WORKERS, NUM_CLIENTS, total_tasks,
             MAX_EXEC_SLOTS, GLOBAL_TIMEOUT_MS);
    log_push(msg);
    log_push("Colour key: blue=submit  orange=running  "
             "green=done  red=timeout  yellow=monitor  purple=scale");
}

static void stop_threads(void) {
    int i;

    for (i = 0; i < NUM_CLIENTS; i++)
        pthread_join(g_clients[i], NULL);
    free(g_clients);
    g_clients = NULL;

    g_shutdown = 1;

    for (i = 0; i < num_worker_handles; i++)
        pthread_join(worker_handles[i], NULL);

    pthread_join(monitor_handle, NULL);

    sort_finished();
    engine_end_ms = get_time_ms();
    log_push("All tasks done. All threads joined. Results ready.");
}

static void do_scale_up(void) {
    char msg[80];
    msg[0] = '\0';

    pthread_mutex_lock(&scale_lock);
    if (target_workers < MAX_WORKERS) {
        target_workers++;
        if (num_worker_handles < target_workers) {
            int *id = malloc(sizeof(int));
            *id = num_worker_handles + 1;
            pthread_create(&worker_handles[num_worker_handles++],
                           NULL, worker_thread, id);
            snprintf(msg, sizeof(msg),
                     "[SCALE] New worker W%d spawned. Target: %d threads: %d",
                     *id, target_workers, num_worker_handles);
        } else {
            snprintf(msg, sizeof(msg),
                     "[SCALE] Worker W%d reactivated. Target: %d",
                     target_workers, target_workers);
        }
    }
    pthread_mutex_unlock(&scale_lock);
    if (msg[0]) log_push(msg);
}

static void do_scale_down(void) {
    char msg[80];
    msg[0] = '\0';

    pthread_mutex_lock(&scale_lock);
    if (target_workers > 1) {
        target_workers--;
        snprintf(msg, sizeof(msg),
                 "[SCALE] W%d set idle. Target: %d (thread sleeps)",
                 target_workers + 1, target_workers);
    }
    pthread_mutex_unlock(&scale_lock);
    if (msg[0]) log_push(msg);
}


static void draw_panel(int x, int y, int w, int h) {
    DrawRectangleRounded((Rectangle){x, y, w, h}, 0.06f, 8, C_PANEL);
    DrawRectangleRoundedLines((Rectangle){x, y, w, h}, 0.06f, 8, C_BORDER);
}

static int draw_button(int x, int y, int w, int h,
                        const char *lbl, Color col) {
    Rectangle r = {x, y, w, h};
    int hov = CheckCollisionPointRec(GetMousePosition(), r);
    DrawRectangleRounded(r, 0.3f, 8, hov ? Fade(col, 0.82f) : col);
    DrawRectangleRoundedLines(r, 0.3f, 8, Fade(WHITE, 0.28f));
    int tw = MeasureText(lbl, 18);
    DrawText(lbl, x + (w - tw) / 2, y + (h - 18) / 2, 18, WHITE);
    return hov && IsMouseButtonReleased(MOUSE_LEFT_BUTTON);
}

static int draw_field(int x, int y, int w, int h,
                       char *buf, int maxlen, int active,
                       const char *placeholder) {
    Rectangle r = {x, y, w, h};
    int clicked = CheckCollisionPointRec(GetMousePosition(), r)
                  && IsMouseButtonReleased(MOUSE_LEFT_BUTTON);
    DrawRectangleRec(r, C_BG);
    DrawRectangleLinesEx(r, 1.5f, active ? C_ACCENT : C_BORDER);
    const char *disp = (buf[0] == '\0' && !active) ? placeholder : buf;
    Color tc = (buf[0] == '\0' && !active) ? C_DIM : C_TEXT;
    DrawText(disp, x + 8, y + (h - 18) / 2, 18, tc);
    if (active && ((int)(GetTime() * 2) % 2 == 0)) {
        int cx = x + 8 + MeasureText(buf, 18);
        DrawLine(cx, y + 6, cx, y + h - 6, C_ACCENT);
    }
    if (active) {
        int key = GetCharPressed();
        while (key > 0) {
            int len = (int)strlen(buf);
            if (len < maxlen - 1 && key >= 32 && key <= 125)
                { buf[len] = (char)key; buf[len + 1] = '\0'; }
            key = GetCharPressed();
        }
        if (IsKeyPressed(KEY_BACKSPACE) && strlen(buf) > 0)
            buf[strlen(buf) - 1] = '\0';
    }
    return clicked;
}

static void draw_title(const char *s, int y) {
    int tw = MeasureText(s, 22);
    DrawText(s, (WIN_W - tw) / 2, y, 22, C_ACCENT);
}

static void draw_sub(const char *s, int y) {
    int tw = MeasureText(s, 15);
    DrawText(s, (WIN_W - tw) / 2, y, 15, C_DIM);
}


#define SCREEN_CONFIG   0
#define SCREEN_TYPES    1
#define SCREEN_INPUTS   2
#define SCREEN_RUNNING  3
#define SCREEN_RESULTS  4

int screen = SCREEN_CONFIG;

char cfg_workers[8]  = "3";
char cfg_clients[8]  = "2";
char cfg_tasks[8]    = "3";
char cfg_slots[8]    = "2";
char cfg_timeout[8]  = "800";
int  cfg_active      = 0;
char cfg_err[128]    = "";

int type_sel[TASK_TYPE_COUNT] = {0, 0};

int  input_idx      = 0;
int  last_input_idx = -1;    
int  input_field    = 0;
char in_a[32]       = "";
char in_op[4]       = "";
char in_b[32]       = "";
char in_src[256]    = "";
char in_dst[256]    = "";
char in_simtime[16] = "";   
char in_err[128]    = "";

int threads_started = 0;
int g_done          = 0;

int res_scroll = 0;
int res_tab    = 0;   
int out_task   = 0;

static void draw_config(void) {
    draw_title("CLOUD TASK ORCHESTRATION ENGINE v5.0", 24);
    draw_sub("Step 1 / 3  —  System Configuration", 54);
    draw_panel(PAD, 74, WIN_W - 2 * PAD, 336);

    const char *labels[] = {
        "Number of Workers",
        "Number of Clients",
        "Tasks per Client",
        "Max Concurrent Exec Slots",
        "Global Task Timeout (ms)"
    };
    char *bufs[] = { cfg_workers, cfg_clients, cfg_tasks,
                     cfg_slots, cfg_timeout };

    int i;
    for (i = 0; i < 5; i++) {
        int fy = 92 + i * 60;
        DrawText(labels[i], PAD + 16, fy + 9, 18, C_TEXT);
        if (draw_field(WIN_W - 200 - PAD, fy, 180, 36,
                       bufs[i], 7, cfg_active == i, "..."))
            cfg_active = i;
    }

    draw_panel(PAD, 420, WIN_W - 2 * PAD, 110);
    DrawText("MANDATORY  (4/4):", PAD + 14, 432, 14, C_ACCENT);
    DrawText("Shared queue+mutex   Fixed thread pool   "
             "Semaphore exec slots   Task completion reporting",
             PAD + 14, 452, 13, C_TEXT);
    DrawText("ADDITIONAL (5/5):", PAD + 14, 474, 14, C_GREEN);
    DrawText("Priority scheduling   Timeout handling   "
             "Dynamic worker scaling   Monitoring thread   Perf stats",
             PAD + 14, 494, 13, C_TEXT);

    if (cfg_err[0])
        DrawText(cfg_err, PAD + 16, 400, 15, C_RED);

    if (draw_button(WIN_W - BTN_W - PAD, WIN_H - BTN_H - PAD,
                    BTN_W, BTN_H, "Next  →", C_ACCENT)) {
        int w = atoi(cfg_workers), c = atoi(cfg_clients),
            t = atoi(cfg_tasks),   s = atoi(cfg_slots),
            to= atoi(cfg_timeout);
        if (w <= 0 || c <= 0 || t <= 0 || s <= 0 || to <= 0)
            strncpy(cfg_err, "All values must be positive integers.", 127);
        else if (w > MAX_WORKERS || c > 16 || t > 16 || s > 16)
            strncpy(cfg_err, "Workers ≤ 16, Clients ≤ 16, Tasks ≤ 16, Slots ≤ 16.", 127);
        else {
            cfg_err[0]        = '\0';
            NUM_WORKERS       = w;
            NUM_CLIENTS       = c;
            TASKS_PER_CLIENT  = t;
            MAX_EXEC_SLOTS    = s;
            GLOBAL_TIMEOUT_MS = to;
            total_tasks       = c * t;
            screen = SCREEN_TYPES;
        }
    }
}

static void draw_types(void) {
    draw_title("SELECT TASK TYPES", 24);
    draw_sub("Step 2 / 3  —  Choose at least one type", 54);
    draw_panel(PAD, 74, WIN_W - 2 * PAD, 230);

    const char *desc[] = {
        "COMPUTE  —  Arithmetic: first_number  operator  second_number",
        "IO       —  File copy:  source_path   →  destination_path"
    };
    int i;
    for (i = 0; i < TASK_TYPE_COUNT; i++) {
        int ry = 96 + i * 92;
        Rectangle r = {PAD + 14, ry, WIN_W - 2 * PAD - 28, 66};
        Color fill = type_sel[i]
                     ? CLITERAL(Color){28, 58, 38, 255} : C_BG;
        DrawRectangleRounded(r, 0.1f, 8, fill);
        DrawRectangleRoundedLines(r, 0.1f, 8,
                                  type_sel[i] ? C_GREEN : C_BORDER);
        DrawText(desc[i], PAD + 26, ry + 22, 18, C_TEXT);
        if (type_sel[i])
            DrawText("[SELECTED]", WIN_W - PAD - 120, ry + 22, 16, C_GREEN);
        if (CheckCollisionPointRec(GetMousePosition(), r)
            && IsMouseButtonReleased(MOUSE_LEFT_BUTTON))
            type_sel[i] = !type_sel[i];
    }

    char note[96];
    snprintf(note, sizeof(note),
             "%d tasks to configure. Priority selectable per task on the next screen.",
             total_tasks);
    DrawText(note, PAD + 14, 320, 15, C_DIM);

    char tinfo[80];
    snprintf(tinfo, sizeof(tinfo),
             "Timeout set to %d ms. Tasks with sim-time above this will be cut short.",
             GLOBAL_TIMEOUT_MS);
    DrawText(tinfo, PAD + 14, 342, 14, C_ORANGE);

    if (draw_button(PAD, WIN_H - BTN_H - PAD, BTN_W, BTN_H, "← Back", C_DIM))
        screen = SCREEN_CONFIG;

    if (draw_button(WIN_W - BTN_W - PAD, WIN_H - BTN_H - PAD,
                    BTN_W, BTN_H, "Next  →", C_ACCENT)) {
        selected_count = 0;
        int i2;
        for (i2 = 0; i2 < TASK_TYPE_COUNT; i2++)
            if (type_sel[i2]) selected_types[selected_count++] = i2;
        if (selected_count == 0) {
            selected_count = 2;
            selected_types[0] = 0; selected_types[1] = 1;
        }
        
        int j;
        for (j = 0; j < total_tasks; j++) {
            all_inputs[j].type       = selected_types[j % selected_count];
            all_inputs[j].priority   = PRIORITY_MED;
            all_inputs[j].timeout_ms = GLOBAL_TIMEOUT_MS;
            if (all_inputs[j].type == TASK_COMPUTE)
                all_inputs[j].exec_time_ms = 200 + rand() % 600;
            else
                all_inputs[j].exec_time_ms = 300 + rand() % 700;
        }
        input_idx      = 0;
        last_input_idx = -1;
        input_field    = 0;
        in_a[0] = in_op[0] = in_b[0] = in_src[0] = in_dst[0] = '\0';
        in_simtime[0] = in_err[0] = '\0';
        screen = SCREEN_INPUTS;
    }
}

static void draw_inputs(void) {
    if (input_idx >= total_tasks) { screen = SCREEN_RUNNING; return; }

    int type = all_inputs[input_idx].type;
    int pri  = all_inputs[input_idx].priority;

    if (input_idx != last_input_idx) {
        snprintf(in_simtime, sizeof(in_simtime),
                 "%d", all_inputs[input_idx].exec_time_ms);
        in_a[0] = in_op[0] = in_b[0] = '\0';
        in_src[0] = in_dst[0] = '\0';
        in_err[0] = '\0';
        input_field    = 0;
        last_input_idx = input_idx;
    }

    char hdr[80];
    snprintf(hdr, sizeof(hdr), "Task %d of %d  [%s]",
             input_idx + 1, total_tasks, TYPE_LABEL[type]);
    draw_title(hdr, 24);
    draw_sub("Step 3 / 3  —  Set priority, sim-time, and task inputs", 54);
    draw_panel(PAD, 74, WIN_W - 2 * PAD, 410);

    DrawText("Priority:", PAD + 16, 90, 17, C_TEXT);
    const char *pnames[] = { "LOW", "MED", "HIGH" };
    Color pcols[]  = { C_DIM, C_ORANGE, C_RED };
    int pi;
    for (pi = 0; pi < 3; pi++) {
        Color bc = (pri == pi) ? pcols[pi] : C_PANEL;
        if (draw_button(PAD + 120 + pi * 96, 84, 86, 30, pnames[pi], bc))
            all_inputs[input_idx].priority = pi;
    }
    
    DrawText("Sim time (ms):", PAD + 16, 130, 17, C_TEXT);
    if (draw_field(PAD + 160, 124, 120, 30, in_simtime, 8,
                   input_field == 4, "e.g. 600"))
        input_field = 4;

    int sim_val = (in_simtime[0]) ? atoi(in_simtime)
                                  : all_inputs[input_idx].exec_time_ms;
    int will_timeout = (sim_val > GLOBAL_TIMEOUT_MS);
    char tinfo[80];
    snprintf(tinfo, sizeof(tinfo), "Timeout: %d ms  →  %s",
             GLOBAL_TIMEOUT_MS,
             will_timeout ? "WILL TIMEOUT !" : "Will complete OK");
    DrawText(tinfo, PAD + 292, 130, 15,
             will_timeout ? C_RED : C_GREEN);

    DrawLine(PAD + 8, 162, WIN_W - PAD - 8, 162, C_BORDER);

    if (type == TASK_COMPUTE) {
        DrawText("First Number",      PAD + 16, 180, 17, C_TEXT);
        DrawText("Operator (+,-,*/)", PAD + 16, 226, 17, C_TEXT);
        DrawText("Second Number",     PAD + 16, 272, 17, C_TEXT);
        if (draw_field(PAD + 250, 174, 180, 32, in_a,  16,
                       input_field == 0, "e.g. 42"))  input_field = 0;
        if (draw_field(PAD + 250, 220, 180, 32, in_op,  2,
                       input_field == 1, "+ - * /"))  input_field = 1;
        if (draw_field(PAD + 250, 266, 180, 32, in_b,  16,
                       input_field == 2, "e.g. 7"))   input_field = 2;
    } else {
        DrawText("Source File Path",      PAD + 16, 188, 17, C_TEXT);
        DrawText("Destination File Path", PAD + 16, 256, 17, C_TEXT);
        if (draw_field(PAD + 16, 212, WIN_W - 2 * PAD - 32, 32,
                       in_src, 255, input_field == 0, "/path/to/source.txt"))
            input_field = 0;
        if (draw_field(PAD + 16, 280, WIN_W - 2 * PAD - 32, 32,
                       in_dst, 255, input_field == 1, "/path/to/dest.txt"))
            input_field = 1;
    }

    if (in_err[0])
        DrawText(in_err, PAD + 16, 336, 15, C_RED);

    int i, max_dots = (total_tasks < 42) ? total_tasks : 42;
    for (i = 0; i < max_dots; i++) {
        Color dc = (i < input_idx)    ? C_GREEN
                 : (i == input_idx)   ? C_ACCENT : C_BORDER;
        DrawCircle(PAD + 16 + i * 20, 430, 6, dc);
    }

    if (draw_button(PAD, WIN_H - BTN_H - PAD, BTN_W, BTN_H, "← Back", C_DIM)) {
        if (input_idx > 0) { input_idx--; input_field = 0; }
        else screen = SCREEN_TYPES;
    }

    if (draw_button(WIN_W - BTN_W - PAD, WIN_H - BTN_H - PAD,
                    BTN_W, BTN_H, "Next  →", C_ACCENT)) {
        in_err[0] = '\0';
        if (in_simtime[0]) {
            int sv = atoi(in_simtime);
            if (sv > 0) all_inputs[input_idx].exec_time_ms = sv;
        }
        if (type == TASK_COMPUTE) {
            if (!in_a[0] || !in_op[0] || !in_b[0])
                strncpy(in_err, "Fill all three compute fields.", 127);
            else {
                all_inputs[input_idx].num_a = (float)atof(in_a);
                all_inputs[input_idx].op    = in_op[0];
                all_inputs[input_idx].num_b = (float)atof(in_b);
                input_idx++;
                in_a[0] = in_op[0] = in_b[0] = '\0';
            }
        } else {
            if (!in_src[0] || !in_dst[0])
                strncpy(in_err, "Both file paths are required.", 127);
            else {
                strncpy(all_inputs[input_idx].src_file,  in_src, 255);
                strncpy(all_inputs[input_idx].dest_file, in_dst, 255);
                input_idx++;
                in_src[0] = in_dst[0] = '\0';
            }
        }
        if (input_idx >= total_tasks) screen = SCREEN_RUNNING;
    }
}

static void check_done(void) {
    if (g_done) return;
    pthread_mutex_lock(&stats_lock);
    int done = (completed_tasks >= total_tasks);
    pthread_mutex_unlock(&stats_lock);
    if (done) {
        stop_threads();
        g_done = 1;
    }
}

static void draw_running(void) {
    if (!threads_started) {
        launch_threads();
        threads_started = 1;
    }
    check_done();

    draw_title("EXECUTION IN PROGRESS", 14);

    pthread_mutex_lock(&stats_lock);
    int done_n = completed_tasks;
    int tout_n = timeout_tasks;
    pthread_mutex_unlock(&stats_lock);

    float pct = (total_tasks > 0) ? (float)done_n / total_tasks : 0.0f;
    int bx = PAD, by = 42, bw = WIN_W - 2 * PAD, bh = 18;
    DrawRectangleRounded((Rectangle){bx, by, bw, bh}, 0.5f, 8, C_PANEL);
    DrawRectangleRounded((Rectangle){bx, by, (int)(bw * pct), bh}, 0.5f, 8,
                          C_ACCENT);
    char pstr[56];
    snprintf(pstr, sizeof(pstr), "%d / %d  (%.0f%%)",
             done_n, total_tasks, pct * 100.0f);
    int pw = MeasureText(pstr, 14);
    DrawText(pstr, bx + (bw - pw) / 2, by + 2, 14, WHITE);

    pthread_mutex_lock(&scale_lock);
    int tw = target_workers;
    pthread_mutex_unlock(&scale_lock);

    DrawText("Workers:", PAD, 68, 14, C_DIM);
    if (draw_button(PAD + 72, 62, 28, 24, "-", C_RED)   && !g_done) do_scale_down();
    char wnum[8]; snprintf(wnum, 8, " %d ", tw);
    DrawText(wnum, PAD + 106, 68, 14, WHITE);
    if (draw_button(PAD + 128, 62, 28, 24, "+", C_GREEN) && !g_done) do_scale_up();
    DrawText("← scale up/down at runtime", PAD + 164, 68, 13, C_DIM);

    char tstr[56];
    snprintf(tstr, sizeof(tstr), "Timeout: %d ms  |  Timed out: %d",
             GLOBAL_TIMEOUT_MS, tout_n);
    DrawText(tstr, WIN_W - 268, 68, 13, C_ORANGE);

    draw_panel(PAD, 92, WIN_W - 2 * PAD, WIN_H - 92 - 48);

    pthread_mutex_lock(&log_lock);
    int vis = 21, start = log_scroll;
    if (start + vis > log_count) start = log_count - vis;
    if (start < 0) start = 0;
    int i;
    for (i = 0; i < vis && (start + i) < log_count; i++) {
        const char *ln = log_lines[start + i];
        Color lc = C_TEXT;
        if (strstr(ln, "[MON]"))     lc = C_YELLOW;  
        if (strstr(ln, "SUBMITTED")) lc = C_ACCENT;
        if (strstr(ln, "ACQUIRED"))  lc = C_ORANGE;
        if (strstr(ln, "COMPLETED")) lc = C_GREEN;
        if (strstr(ln, "TIMEOUT"))   lc = C_RED;
        if (strstr(ln, "RELEASED"))  lc = C_DIM;
        if (strstr(ln, "[SCALE]"))   lc = C_PURPLE;  
        if (strstr(ln, "exiting"))   lc = C_DIM;
        DrawText(ln, PAD + 10, 100 + i * 22, 14, lc);
    }
    pthread_mutex_unlock(&log_lock);

    if (draw_button(WIN_W - 54 - PAD, 94,  50, 24, "▲ Up", C_DIM)
        && log_scroll > 0) log_scroll--;
    if (draw_button(WIN_W - 54 - PAD, 122, 50, 24, "▼ Dn", C_DIM)
        && log_scroll < log_count - vis) log_scroll++;

    DrawText("blue=submit  orange=acquired  green=done  "
             "red=timeout  yellow=monitor  purple=scale",
             PAD + 10, WIN_H - 40, 12, C_DIM);

    if (g_done) {
        if (draw_button(WIN_W - BTN_W - PAD, WIN_H - BTN_H - PAD,
                        BTN_W, BTN_H, "Results  →", C_GREEN)) {
            res_scroll = 0; res_tab = 0; out_task = 0;
            screen = SCREEN_RESULTS;
        }
    } else {
        DrawText("Please wait...", WIN_W - 142, WIN_H - 36, 15, C_DIM);
    }
}

static void draw_results(void) {
    draw_title("RESULTS", 14);

    if (draw_button(PAD,       40, 190, 30, "Execution Order",
                    res_tab == 0 ? C_ACCENT : C_PANEL)) res_tab = 0;
    if (draw_button(PAD + 200, 40, 160, 30, "Task Outputs",
                    res_tab == 1 ? C_ACCENT : C_PANEL)) res_tab = 1;
    if (draw_button(PAD + 370, 40, 190, 30, "Perf Statistics",
                    res_tab == 2 ? C_ACCENT : C_PANEL)) res_tab = 2;

    draw_panel(PAD, 78, WIN_W - 2 * PAD, WIN_H - 140);

    if (res_tab == 0) {
        int hx = PAD + 12;
        DrawText("Task",      hx,       88, 14, C_ACCENT);
        DrawText("Client",    hx + 56,  88, 14, C_ACCENT);
        DrawText("Type",      hx + 136, 88, 14, C_ACCENT);
        DrawText("Priority",  hx + 236, 88, 14, C_ACCENT);
        DrawText("Status",    hx + 336, 88, 14, C_ACCENT);
        DrawText("Time(ms)",  hx + 446, 88, 14, C_ACCENT);
        DrawLine(PAD + 8, 106, WIN_W - PAD - 8, 106, C_BORDER);

        int vis = 19, st = res_scroll, i;
        for (i = 0; i < vis && (st + i) < finished_count; i++) {
            Task *t = &finished_tasks[st + i];
            int ry = 112 + i * 22;
            if (i % 2 == 0)
                DrawRectangle(PAD + 8, ry - 2, WIN_W - 2 * PAD - 16, 22,
                              CLITERAL(Color){34, 34, 54, 255});
            char tmp[40];
            snprintf(tmp, 40, "#%d", t->id);
            DrawText(tmp, hx,       ry, 13, C_TEXT);
            snprintf(tmp, 40, "C%d", t->client_id);
            DrawText(tmp, hx + 56,  ry, 13, C_TEXT);
            DrawText(TYPE_LABEL[t->type], hx + 136, ry, 13, C_TEXT);

            Color pc = (t->priority == PRIORITY_HIGH) ? C_RED
                     : (t->priority == PRIORITY_MED)  ? C_ORANGE
                                                       : C_DIM;
            DrawText(PRI_LABEL[t->priority], hx + 236, ry, 13, pc);

            Color sc = (t->status == STATUS_DONE) ? C_GREEN : C_RED;
            DrawText((t->status == STATUS_DONE) ? "DONE" : "TIMEOUT",
                     hx + 336, ry, 13, sc);

            snprintf(tmp, 40, "%d", t->actual_ms);
            DrawText(tmp, hx + 446, ry, 13, C_TEXT);
        }
        if (draw_button(WIN_W - 54 - PAD,  80, 48, 24, "▲", C_DIM)
            && res_scroll > 0) res_scroll--;
        if (draw_button(WIN_W - 54 - PAD, 108, 48, 24, "▼", C_DIM)
            && res_scroll < finished_count - vis) res_scroll++;

    } else if (res_tab == 1) {
        int i;
        for (i = 0; i < finished_count && i < 16; i++) {
            int bx2 = PAD + 12 + i * 52;
            Color bc2 = (i == out_task) ? C_ACCENT : C_PANEL;
            char lbl[8]; snprintf(lbl, 8, "#%d", finished_tasks[i].id);
            if (draw_button(bx2, 84, 46, 26, lbl, bc2)) out_task = i;
        }
        DrawLine(PAD + 8, 116, WIN_W - PAD - 8, 116, C_BORDER);

        if (out_task < finished_count) {
            Task *t = &finished_tasks[out_task];
            char hdr2[100];
            snprintf(hdr2, sizeof(hdr2),
                     "Task #%02d  |  Client %d  |  %s  |  PRI:%s  |  %s  |  %d ms",
                     t->id, t->client_id, TYPE_LABEL[t->type],
                     PRI_LABEL[t->priority],
                     t->status == STATUS_DONE ? "DONE" : "TIMEOUT",
                     t->actual_ms);
            DrawText(hdr2, PAD + 12, 124, 14, C_ORANGE);
            DrawLine(PAD + 8, 143, WIN_W - PAD - 8, 143, C_BORDER);
            int j;
            for (j = 0; j < t->out.count; j++)
                DrawText(t->out.lines[j], PAD + 14, 150 + j * 22, 15, C_TEXT);
        }

    } else {
        pthread_mutex_lock(&stats_lock);
        int    comp   = completed_tasks;
        int    tout   = timeout_tasks;
        double texec  = total_exec_ms;
        pthread_mutex_unlock(&stats_lock);

        double engine_ms = (engine_end_ms > engine_start_ms)
                           ? (engine_end_ms - engine_start_ms) : 1.0;
        double avg_exec  = (comp > 0) ? texec / comp : 0.0;
        double throughput= (engine_ms > 0)
                           ? (comp * 1000.0 / engine_ms) : 0.0;
        int success = comp - tout;

        int ly = 92, sx = PAD + 20, vx = PAD + 310, fs = 17;

        DrawText("Total tasks submitted:",    sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%d", total_tasks);
          DrawText(v, vx, ly, fs, C_ACCENT); ly += 38; }

        DrawText("Tasks completed (DONE):",   sx, ly, fs, C_TEXT);
        { char v[48]; snprintf(v, 48, "%d  (%.0f%%)", success,
                               success * 100.0 / (total_tasks ? total_tasks : 1));
          DrawText(v, vx, ly, fs, C_GREEN); ly += 38; }

        DrawText("Tasks timed out:",          sx, ly, fs, C_TEXT);
        { char v[48]; snprintf(v, 48, "%d  (%.0f%%)", tout,
                               tout * 100.0 / (total_tasks ? total_tasks : 1));
          DrawText(v, vx, ly, fs, tout > 0 ? C_RED : C_DIM); ly += 38; }

        DrawText("Average exec time:",        sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%.1f ms", avg_exec);
          DrawText(v, vx, ly, fs, C_ORANGE); ly += 38; }

        DrawText("Total engine runtime:",     sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%.0f ms", engine_ms);
          DrawText(v, vx, ly, fs, C_TEXT); ly += 38; }

        DrawText("Throughput:",               sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%.2f tasks / sec", throughput);
          DrawText(v, vx, ly, fs, C_GREEN); ly += 38; }

        DrawText("Worker threads created:",   sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%d initial  +  %d scaled up",
                               NUM_WORKERS, num_worker_handles - NUM_WORKERS);
          DrawText(v, vx, ly, fs, C_TEXT); ly += 38; }

        DrawText("Exec slot concurrency:",    sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%d simultaneous", MAX_EXEC_SLOTS);
          DrawText(v, vx, ly, fs, C_TEXT); ly += 38; }

        DrawText("Timeout limit:",            sx, ly, fs, C_TEXT);
        { char v[32]; snprintf(v, 32, "%d ms", GLOBAL_TIMEOUT_MS);
          DrawText(v, vx, ly, fs, C_ORANGE); }
    }

    char sum[128];
    snprintf(sum, sizeof(sum),
             "Completed:%d/%d  Timeout:%d  Workers:%d  "
             "ExecSlots:%d  Timeout:%d ms",
             finished_count, total_tasks, timeout_tasks,
             NUM_WORKERS, MAX_EXEC_SLOTS, GLOBAL_TIMEOUT_MS);
    DrawText(sum, PAD + 12, WIN_H - 54, 13, C_DIM);

    if (draw_button(PAD, WIN_H - BTN_H - PAD, BTN_W, BTN_H,
                    "←  Restart", C_DIM)) {
        screen          = SCREEN_CONFIG;
        threads_started = 0;
        g_done          = 0;
        cfg_err[0] = in_err[0] = '\0';
        in_a[0] = in_op[0] = in_b[0] = '\0';
        in_src[0] = in_dst[0] = in_simtime[0] = '\0';
        last_input_idx = -1;
        int k;
        for (k = 0; k < TASK_TYPE_COUNT; k++) type_sel[k] = 0;
    }
}

int main(void) {
    srand(42);

    SetConfigFlags(FLAG_MSAA_4X_HINT);
    InitWindow(WIN_W, WIN_H, "Cloud Task Orchestration Engine  v5.0");
    SetTargetFPS(60);

    while (!WindowShouldClose()) {
        BeginDrawing();
        ClearBackground(C_BG);

        switch (screen) {
            case SCREEN_CONFIG:  draw_config();  break;
            case SCREEN_TYPES:   draw_types();   break;
            case SCREEN_INPUTS:  draw_inputs();  break;
            case SCREEN_RUNNING: draw_running(); break;
            case SCREEN_RESULTS: draw_results(); break;
        }

        EndDrawing();
    }

    if (threads_started && !g_done) {
        g_shutdown = 1;
        int i;
        if (g_clients) {
            for (i = 0; i < NUM_CLIENTS; i++) pthread_join(g_clients[i], NULL);
            free(g_clients);
        }
        for (i = 0; i < num_worker_handles; i++)
            pthread_join(worker_handles[i], NULL);
        pthread_join(monitor_handle, NULL);
    }

    CloseWindow();
    return 0;
}
