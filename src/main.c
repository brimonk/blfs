#define COMMON_IMPLEMENTATION
#include "common.h"

#include "cJSON.h"
#include "mongoose.h"

#include <unistd.h>
#include <signal.h>

static bool running = true;

void signal_handler(int sig)
{
    running = false;
}

static void event_handler(struct mg_connection *conn, int ev, void *ev_data)
{
    if (ev == MG_EV_HTTP_MSG) {
        struct mg_http_message *hm = (struct mg_http_message *)ev_data;
        if (mg_match(hm->uri, mg_str("/api/hello"), NULL)) {
            mg_http_reply(conn, 200, "", "{%m:%d}\n", MG_ESC("status"), 1);
        } else {
            struct mg_http_serve_opts opts = {
                .root_dir = ".",
                .fs = &mg_fs_posix
            };
            mg_http_serve_dir(conn, hm, &opts);
        }
    }
}

int main(int argc, char **argv)
{
    signal(SIGINT, signal_handler);

    struct mg_mgr mgr;
    mg_mgr_init(&mgr);

    mg_http_listen(&mgr, "http://0.0.0.0:6000", event_handler, NULL);

    while (running) {
        mg_mgr_poll(&mgr, 200);
    }
}
