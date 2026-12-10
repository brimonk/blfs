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
static sqlite3 *db = NULL;

void signal_handler(int sig)
{
    (void) sig;
    running = false;
}

// ---------------------------------------------------------------------------
// Database helpers
// ---------------------------------------------------------------------------

static bool db_init(const char *path)
{
    int rc = sqlite3_open_v2(path, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, NULL);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "Cannot open database '%s': %s\n", path,
                db == NULL ? "out of memory" : sqlite3_errmsg(db));
        if (db != NULL) sqlite3_close(db);
        db = NULL;
        return false;
    }

    sqlite3_busy_timeout(db, 5000);

    const char *schema =
        "CREATE TABLE IF NOT EXISTS blobs ("
        "  id   INTEGER PRIMARY KEY AUTOINCREMENT,"
        "  size INTEGER NOT NULL"
        ");"
        "CREATE TABLE IF NOT EXISTS chunks ("
        "  blob_id INTEGER NOT NULL,"
        "  seq     INTEGER NOT NULL,"
        "  data    BLOB NOT NULL,"
        "  PRIMARY KEY (blob_id, seq)"
        ") WITHOUT ROWID;"
        "CREATE TABLE IF NOT EXISTS objects ("
        "  oid     TEXT PRIMARY KEY NOT NULL,"
        "  blob_id INTEGER NOT NULL"
        ");"
        // Drop data left behind by uploads interrupted by a crash.
        "DELETE FROM chunks WHERE blob_id NOT IN (SELECT blob_id FROM objects);"
        "DELETE FROM blobs WHERE id NOT IN (SELECT blob_id FROM objects)";

    char *err = NULL;
    if (sqlite3_exec(db, schema, NULL, NULL, &err) != SQLITE_OK) {
        fprintf(stderr, "Cannot create schema: %s\n", err == NULL ? sqlite3_errmsg(db) : err);
        sqlite3_free(err);
        sqlite3_close(db);
        db = NULL;
        return false;
    }

    return true;
}

// Git LFS oids are 64 lowercase hex characters (sha256).
static bool oid_is_valid(const char *s, size_t len)
{
    if (len != 64) return false;

    for (size_t i = 0; i < len; i++) {
        char c = s[i];
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
            return false;
        }
    }

    return true;
}

static void oid_lower(const char *s, char out[65])
{
    for (size_t i = 0; i < 64; i++) {
        char c = s[i];
        out[i] = (c >= 'A' && c <= 'F') ? c + ('a' - 'A') : c;
    }
    out[64] = '\0';
}

static bool object_exists(const char *oid, sqlite3_int64 *size)
{
    sqlite3_stmt *stmt = NULL;
    bool exists = false;

    int rc = sqlite3_prepare_v2(db,
                                "SELECT b.size FROM objects o JOIN blobs b ON b.id = o.blob_id "
                                "WHERE o.oid = ?1",
                                -1, &stmt, NULL);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "object_exists prepare failed: %s\n", sqlite3_errmsg(db));
        return false;
    }

    sqlite3_bind_text(stmt, 1, oid, -1, SQLITE_STATIC);

    if (sqlite3_step(stmt) == SQLITE_ROW) {
        exists = true;
        if (size != NULL) *size = sqlite3_column_int64(stmt, 0);
    }

    sqlite3_finalize(stmt);
    return exists;
}

#define UPLOAD_CHUNK_SIZE (256 * 1024)

typedef struct {
    char oid[65];

    sqlite3_int64 blob_id;
    sqlite3_int64 next_seq;
    mg_sha256_ctx sha;

    size_t expected;
    size_t received;

    size_t buf_len;
    unsigned char buf[UPLOAD_CHUNK_SIZE];

    bool begun;
    bool failed;
} upload_state;

static bool upload_flush(upload_state *st)
{
    if (st->buf_len == 0) return true;

    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(db,
                                "INSERT INTO chunks (blob_id, seq, data) VALUES (?1, ?2, ?3)",
                                -1, &stmt, NULL);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "chunk prepare failed: %s\n", sqlite3_errmsg(db));
        st->failed = true;
        return false;
    }

    sqlite3_bind_int64(stmt, 1, st->blob_id);
    sqlite3_bind_int64(stmt, 2, st->next_seq);
    sqlite3_bind_blob(stmt, 3, st->buf, (int) st->buf_len, SQLITE_TRANSIENT);

    rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        fprintf(stderr, "chunk insert failed: %s\n", sqlite3_errmsg(db));
        st->failed = true;
        return false;
    }

    st->next_seq++;
    st->buf_len = 0;
    return true;
}

static void upload_discard_blob(upload_state *st)
{
    if (st->blob_id == 0) return;

    sqlite3_stmt *stmt = NULL;

    if (sqlite3_prepare_v2(db, "DELETE FROM chunks WHERE blob_id = ?1", -1, &stmt, NULL) ==
        SQLITE_OK) {
        sqlite3_bind_int64(stmt, 1, st->blob_id);
        sqlite3_step(stmt);
    }
    sqlite3_finalize(stmt);
    stmt = NULL;

    if (sqlite3_prepare_v2(db, "DELETE FROM blobs WHERE id = ?1", -1, &stmt, NULL) ==
        SQLITE_OK) {
        sqlite3_bind_int64(stmt, 1, st->blob_id);
        sqlite3_step(stmt);
    }
    sqlite3_finalize(stmt);

    st->blob_id = 0;
}

// Link the finished blob to its oid. This is deliberately the only write
// transaction: it is short, so parallel uploads do not block each other.
static bool upload_commit_mapping(upload_state *st)
{
    char *err = NULL;
    sqlite3_stmt *stmt = NULL;
    sqlite3_int64 old_blob = 0;

    if (sqlite3_exec(db, "BEGIN IMMEDIATE", NULL, NULL, &err) != SQLITE_OK) {
        fprintf(stderr, "BEGIN failed: %s\n", err == NULL ? sqlite3_errmsg(db) : err);
        sqlite3_free(err);
        return false;
    }

    int rc = sqlite3_prepare_v2(db, "SELECT blob_id FROM objects WHERE oid = ?1",
                                -1, &stmt, NULL);
    if (rc != SQLITE_OK) goto fail;

    sqlite3_bind_text(stmt, 1, st->oid, -1, SQLITE_STATIC);
    if (sqlite3_step(stmt) == SQLITE_ROW) old_blob = sqlite3_column_int64(stmt, 0);
    sqlite3_finalize(stmt);
    stmt = NULL;

    rc = sqlite3_prepare_v2(db,
                            "INSERT OR REPLACE INTO objects (oid, blob_id) VALUES (?1, ?2)",
                            -1, &stmt, NULL);
    if (rc != SQLITE_OK) goto fail;

    sqlite3_bind_text(stmt, 1, st->oid, -1, SQLITE_STATIC);
    sqlite3_bind_int64(stmt, 2, st->blob_id);
    rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    stmt = NULL;
    if (rc != SQLITE_DONE) goto fail;

    if (old_blob > 0 && old_blob != st->blob_id) {
        rc = sqlite3_prepare_v2(db, "DELETE FROM chunks WHERE blob_id = ?1",
                                -1, &stmt, NULL);
        if (rc != SQLITE_OK) goto fail;

        sqlite3_bind_int64(stmt, 1, old_blob);
        rc = sqlite3_step(stmt);
        sqlite3_finalize(stmt);
        stmt = NULL;
        if (rc != SQLITE_DONE) goto fail;

        rc = sqlite3_prepare_v2(db, "DELETE FROM blobs WHERE id = ?1", -1, &stmt, NULL);
        if (rc != SQLITE_OK) goto fail;

        sqlite3_bind_int64(stmt, 1, old_blob);
        rc = sqlite3_step(stmt);
        sqlite3_finalize(stmt);
        stmt = NULL;
        if (rc != SQLITE_DONE) goto fail;
    }

    if (sqlite3_exec(db, "COMMIT", NULL, NULL, &err) != SQLITE_OK) {
        fprintf(stderr, "COMMIT failed: %s\n", err == NULL ? sqlite3_errmsg(db) : err);
        sqlite3_free(err);
        sqlite3_exec(db, "ROLLBACK", NULL, NULL, NULL);
        return false;
    }

    return true;

fail:
    fprintf(stderr, "upload mapping failed: %s\n", sqlite3_errmsg(db));
    if (stmt != NULL) sqlite3_finalize(stmt);
    sqlite3_exec(db, "ROLLBACK", NULL, NULL, NULL);
    return false;
}

static bool upload_begin(upload_state *st, struct mg_http_message *hm)
{
    st->expected = hm->body.len;
    st->received = 0;
    st->buf_len = 0;
    st->next_seq = 0;
    st->failed = false;

    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(db, "INSERT INTO blobs (size) VALUES (?1)", -1, &stmt, NULL);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "upload prepare failed: %s\n", sqlite3_errmsg(db));
        st->failed = true;
        return false;
    }

    sqlite3_bind_int64(stmt, 1, (sqlite3_int64) st->expected);
    rc = sqlite3_step(stmt);
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        fprintf(stderr, "upload insert failed: %s\n", sqlite3_errmsg(db));
        st->failed = true;
        return false;
    }

    st->blob_id = sqlite3_last_insert_rowid(db);

    mg_sha256_init(&st->sha);
    st->begun = true;
    return true;
}

static bool upload_end(upload_state *st)
{
    bool ok = !st->failed && st->received == st->expected;

    unsigned char digest[32];
    mg_sha256_final(digest, &st->sha);

    if (ok) {
        char hex[65];
        static const char digits[] = "0123456789abcdef";

        for (size_t i = 0; i < sizeof(digest); i++) {
            hex[i * 2]     = digits[digest[i] >> 4];
            hex[i * 2 + 1] = digits[digest[i] & 0x0f];
        }
        hex[64] = '\0';

        if (mg_strcmp(mg_str(hex), mg_str(st->oid)) != 0) {
            fprintf(stderr, "Upload hash mismatch for %s\n", st->oid);
            ok = false;
        }
    }

    if (ok) ok = upload_flush(st);
    if (ok) ok = upload_commit_mapping(st);

    return ok;
}

static bool upload_cb(struct mg_http_message *hm, struct mg_str *data, void **user_data)
{
    upload_state *st = (upload_state *) *user_data;
    if (st == NULL) return false;

    if (hm != NULL) {
        // First call: the HTTP headers have arrived, start the upload.
        return upload_begin(st, hm);
    }

    if (data != NULL) {
        // One chunk of the request body.
        if (st->failed || data->len > st->expected - st->received) {
            st->failed = true;
            return false;
        }

        if (data->len > 0) {
            const unsigned char *p = (const unsigned char *) data->buf;
            size_t left = data->len;

            while (left > 0) {
                size_t space = UPLOAD_CHUNK_SIZE - st->buf_len;
                size_t n = left < space ? left : space;

                memcpy(st->buf + st->buf_len, p, n);
                st->buf_len += n;
                p += n;
                left -= n;

                if (st->buf_len == UPLOAD_CHUNK_SIZE && !upload_flush(st)) {
                    return false;
                }
            }

            mg_sha256_update(&st->sha, (const unsigned char *) data->buf, data->len);
            st->received += data->len;
        }

        return true;
    }

    // Final call: commit the object mapping, or throw the blob away.
    bool ok = st->begun && upload_end(st);
    if (!ok) upload_discard_blob(st);
    free(st);
    *user_data = NULL;
    return ok;
}

// ---------------------------------------------------------------------------
// LFS endpoints
// ---------------------------------------------------------------------------

static void endpoint_object_download(struct mg_connection *conn, const char *oid)
{
    sqlite3_stmt *stmt = NULL;
    // Single statement so the size and all chunks come from the same snapshot.
    int rc = sqlite3_prepare_v2(db,
                                "SELECT b.size, c.data FROM objects o "
                                "JOIN blobs b ON b.id = o.blob_id "
                                "LEFT JOIN chunks c ON c.blob_id = o.blob_id "
                                "WHERE o.oid = ?1 ORDER BY c.seq",
                                -1, &stmt, NULL);
    if (rc != SQLITE_OK) {
        fprintf(stderr, "download prepare failed: %s\n", sqlite3_errmsg(db));
        mg_http_reply(conn, 500, "Content-Type: application/json\r\n",
                      "{\"message\":\"Internal server error\"}");
        return;
    }

    sqlite3_bind_text(stmt, 1, oid, -1, SQLITE_STATIC);
    rc = sqlite3_step(stmt);

    if (rc != SQLITE_ROW) {
        if (rc == SQLITE_DONE) {
            mg_http_reply(conn, 404, "Content-Type: application/json\r\n",
                          "{\"message\":\"Object does not exist\"}");
        } else {
            fprintf(stderr, "download query failed: %s\n", sqlite3_errmsg(db));
            mg_http_reply(conn, 500, "Content-Type: application/json\r\n",
                          "{\"message\":\"Internal server error\"}");
        }
        sqlite3_finalize(stmt);
        return;
    }

    sqlite3_int64 total = sqlite3_column_int64(stmt, 0);

    mg_printf(conn,
              "HTTP/1.1 200 OK\r\n"
              "Content-Type: application/octet-stream\r\n"
              "Content-Length: %lld\r\n\r\n",
              (long long) total);

    do {
        const void *chunk = sqlite3_column_blob(stmt, 1);
        int len = sqlite3_column_bytes(stmt, 1);
        if (len > 0) mg_send(conn, chunk, (size_t) len);
    } while ((rc = sqlite3_step(stmt)) == SQLITE_ROW);

    conn->pfn_data = NULL;  // Response finished, can parse next request

    if (rc != SQLITE_DONE) {
        // Headers are already out; the best we can do is log the failure.
        fprintf(stderr, "download failed mid-stream: %s\n", sqlite3_errmsg(db));
    }

    sqlite3_finalize(stmt);
}

static void make_object_href(struct mg_http_message *hm, const char *oid,
                             char *buf, size_t buflen)
{
    struct mg_str *host = mg_http_get_header(hm, "Host");
    struct mg_str *fwd_host = mg_http_get_header(hm, "X-Forwarded-Host");
    struct mg_str *fwd_proto = mg_http_get_header(hm, "X-Forwarded-Proto");

    const char *scheme = "http";
    if (fwd_proto != NULL && mg_strcasecmp(*fwd_proto, mg_str("https")) == 0) {
        scheme = "https";
    }

    if (fwd_host != NULL && fwd_host->len > 0) host = fwd_host;

    if (host != NULL && host->len > 0) {
        mg_snprintf(buf, buflen, "%s://%.*s/objects/%s", scheme,
                    (int) host->len, host->buf, oid);
    } else {
        mg_snprintf(buf, buflen, "/objects/%s", oid);
    }
}

// HANDLES /objects/batch (possibly with a path prefix, e.g. /repo.git/info/lfs)
static void endpoint_objects_batch(struct mg_connection *conn, struct mg_http_message *hm)
{
    struct mg_str body = hm->body;

    struct mg_str operation = mg_json_get_tok(body, "$.operation");
    bool is_download = mg_strcmp(operation, mg_str("\"download\"")) == 0;
    bool is_upload   = mg_strcmp(operation, mg_str("\"upload\"")) == 0;

    if (!is_download && !is_upload) {
        mg_http_reply(conn, 400, "Content-Type: application/vnd.git-lfs+json\r\n",
                      "{\"message\":\"Invalid or missing operation\"}");
        return;
    }

    struct mg_str hash_algo = mg_json_get_tok(body, "$.hash_algo");
    if (hash_algo.buf != NULL &&
        mg_strcasecmp(hash_algo, mg_str("\"sha256\"")) != 0) {
        mg_http_reply(conn, 400, "Content-Type: application/vnd.git-lfs+json\r\n",
                      "{\"message\":\"Unsupported hash algorithm\"}");
        return;
    }

    struct mg_str objects = mg_json_get_tok(body, "$.objects");
    if (objects.buf == NULL || objects.len < 2 || objects.buf[0] != '[') {
        mg_http_reply(conn, 400, "Content-Type: application/vnd.git-lfs+json\r\n",
                      "{\"message\":\"Invalid or missing objects array\"}");
        return;
    }

    struct mg_iobuf out;
    mg_iobuf_init(&out, 4096, 4096);

    mg_xprintf(mg_pfn_iobuf, &out, "{\"transfer\":\"basic\",\"objects\":[");

    bool first = true;
    bool bad = false;
    size_t ofs = 0;
    struct mg_str key, val;

    while ((ofs = mg_json_next(objects, ofs, &key, &val)) != 0) {
        char raw_oid[65];
        size_t oidlen = mg_json_unescape(val, "$.oid", raw_oid, sizeof(raw_oid));
        double size_num = 0;

        if (oidlen != 64 || !oid_is_valid(raw_oid, oidlen) ||
            !mg_json_get_num(val, "$.size", &size_num) || size_num < 0) {
            bad = true;
            break;
        }

        char oid[65];
        oid_lower(raw_oid, oid);

        sqlite3_int64 stored_size = 0;
        bool exists = object_exists(oid, &stored_size);
        sqlite3_int64 size = is_upload ? (sqlite3_int64) size_num
                                       : (exists ? stored_size : (sqlite3_int64) size_num);

        if (!first) mg_xprintf(mg_pfn_iobuf, &out, ",");
        first = false;

        mg_xprintf(mg_pfn_iobuf, &out,
                   "{\"oid\":\"%s\",\"size\":%lld,\"authenticated\":true",
                   raw_oid, (long long) size);

        if (is_download) {
            if (exists) {
                char href[512];
                make_object_href(hm, oid, href, sizeof(href));
                mg_xprintf(mg_pfn_iobuf, &out,
                           ",\"actions\":{\"download\":{\"href\":%m}}",
                           MG_ESC(href));
            } else {
                mg_xprintf(mg_pfn_iobuf, &out,
                           ",\"error\":{\"code\":404,\"message\":\"Object does not exist\"}");
            }
        } else {
            // Upload: if the object already exists, omit actions so the
            // client skips uploading it.
            if (!exists) {
                char href[512];
                make_object_href(hm, oid, href, sizeof(href));
                mg_xprintf(mg_pfn_iobuf, &out,
                           ",\"actions\":{\"upload\":{\"href\":%m}}",
                           MG_ESC(href));
            }
        }

        mg_xprintf(mg_pfn_iobuf, &out, "}");
    }

    if (bad) {
        mg_iobuf_free(&out);
        mg_http_reply(conn, 400, "Content-Type: application/vnd.git-lfs+json\r\n",
                      "{\"message\":\"Invalid object in batch request\"}");
        return;
    }

    mg_xprintf(mg_pfn_iobuf, &out, "]}");

    mg_printf(conn,
              "HTTP/1.1 200 OK\r\n"
              "Content-Type: application/vnd.git-lfs+json\r\n"
              "Content-Length: %lu\r\n\r\n",
              (unsigned long) out.len);
    mg_send(conn, out.buf, out.len);
    conn->pfn_data = NULL;  // Response finished, can parse next request
    mg_iobuf_free(&out);
}

static void event_handler(struct mg_connection *conn, int ev, void *ev_data)
{
    if (ev == MG_EV_HTTP_HDRS) {
        struct mg_http_message *hm = (struct mg_http_message *) ev_data;
        struct mg_str captures[3];

        // Stream uploads straight into SQLite instead of buffering the whole
        // file in the Mongoose connection.
        if (mg_strcmp(hm->method, mg_str("PUT")) == 0 &&
            mg_match(hm->uri, mg_str("#/objects/*"), captures) &&
            oid_is_valid(captures[1].buf, captures[1].len)) {
            upload_state *st = (upload_state *) calloc(1, sizeof(*st));
            if (st == NULL) {
                mg_http_reply(conn, 500, "", "");
                return;
            }

            oid_lower(captures[1].buf, st->oid);
            mg_http_stream_body(conn, hm, upload_cb, st);
        }

        return;
    }

    if (ev != MG_EV_HTTP_MSG) return;

    struct mg_http_message *hm = (struct mg_http_message *) ev_data;
    printf("REQUESTED URL: %*.s\n", (int) hm->uri.len, hm->uri.buf);

    struct mg_str captures[3];

    if (mg_match(hm->uri, mg_str("#/objects/batch"), NULL)) {
        endpoint_objects_batch(conn, hm);
    } else if (mg_match(hm->uri, mg_str("#/objects/*"), captures) &&
               oid_is_valid(captures[1].buf, captures[1].len)) {
        char oid[65];
        oid_lower(captures[1].buf, oid);

        if (mg_strcmp(hm->method, mg_str("GET")) == 0) {
            endpoint_object_download(conn, oid);
        } else {
            mg_http_reply(conn, 405, "Allow: GET, PUT\r\n", "");
        }
    } else if (mg_match(hm->uri, mg_str("/api/hello"), NULL)) {
        mg_http_reply(conn, 200, "", "{%m:%d}\n", MG_ESC("status"), 1);
    } else {
        mg_http_reply(conn, 404, "Content-Type: text/plain\r\n", "Not found\n");
    }
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <database.sqlite3>\n", argv[0]);
        return 1;
    }

    if (!db_init(argv[1])) return 1;

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    struct mg_mgr mgr;
    mg_mgr_init(&mgr);

    if (mg_http_listen(&mgr, "http://0.0.0.0:6000", event_handler, NULL) == NULL) {
        fprintf(stderr, "Cannot listen on http://0.0.0.0:6000\n");
        mg_mgr_free(&mgr);
        sqlite3_close(db);
        return 1;
    }

    while (running) {
        mg_mgr_poll(&mgr, 200);
    }

    mg_mgr_free(&mgr);
    sqlite3_close(db);
    return 0;
}
