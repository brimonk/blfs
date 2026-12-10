#define COMMON_IMPLEMENTATION
#include "common.h"

#include <unistd.h>
#include <signal.h>

#include "mongoose.h"
#include "sqlite3.h"

// NOTE I was originally going to do this with like, parsed out structures, but I kind of just want
// to YOLO this and just operate over the JSON completely.
//
// When I regret it, I'll delete all of that code and go back to what I have, but until then, YOLO.

static bool running = true;

void signal_handler(int sig)
{
    running = false;
}

// HANDLES /objects/batch
static void endpoint_objects_batch(struct mg_connection *conn, struct mg_http_message *hm, struct mg_str captures[3])
{
    int rc;

    int offset, length;

    offset = mg_json_get(hm->body, "$", &length);
    if (offset < 0) { // TODO handle error
    }

    struct mg_str operation = mg_json_get_tok(hm->body, "$.operation");

    bool is_download = mg_strcmp(operation, mg_str("download")) == 0;
    bool is_upload   = mg_strcmp(operation, mg_str("upload")) == 0;

    if (!is_download && !is_upload) {
        // TODO handle error
    }

    if (mg_json_get(hm->body, "$.hash_algo", &length) >= 0) {
    }
}

static void event_handler(struct mg_connection *conn, int ev, void *ev_data)
{
    if (ev == MG_EV_HTTP_MSG) {
        struct mg_http_message *hm = (struct mg_http_message *)ev_data;
        printf("REQUESTED URL: %*.s\n", (int)hm->uri.len, hm->uri.buf);
        struct mg_str captures[3];
        if (mg_match(hm->uri, mg_str("/api/hello"), NULL)) {
            mg_http_reply(conn, 200, "", "{%m:%d}\n", MG_ESC("status"), 1);
        } else if (mg_match(hm->uri, mg_str("/*/*/objects/batch"), captures)) {
            endpoint_objects_batch(conn, hm, captures);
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
