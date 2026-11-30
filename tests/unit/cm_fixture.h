/* Synchronous CM fixture. The id owns a QP only in the message API. */
#include <rdma/rdma_cma.h>
int rdma_getaddrinfo(const char *node, const char *service, const struct rdma_addrinfo *hints,
                     struct rdma_addrinfo **out) {
    (void)node; (void)service; (void)hints;
    *out = calloc(1, sizeof(**out));
    return *out ? 0 : ENOMEM;
}
void rdma_freeaddrinfo(struct rdma_addrinfo *info) { free(info); }
static int cm_id_create(struct rdma_cm_id **out) {
    struct rdma_cm_id *id = calloc(1, sizeof(*id));
    if (!id) return ENOMEM;
    id->verbs = ibv_open_device(&devices[is("cm_other_device") ? 1 : 0]);
    id->event = calloc(1, sizeof(*id->event));
    if (!id->verbs || !id->event) {
        if (id->verbs) ibv_close_device(id->verbs);
        free(id->event);
        free(id);
        return ENOMEM;
    }
    id->event->id = id;
    id->port_num = 1;
    *out = id;
    event("cm_id");
    return 0;
}
int rdma_create_ep(struct rdma_cm_id **out, struct rdma_addrinfo *info, struct ibv_pd *pd,
                   struct ibv_qp_init_attr *attr) {
    (void)info;
    if (pd) return EINVAL;
    int rc = cm_id_create(out);
    if (!rc && attr) {
        rc = rdma_create_qp(*out, NULL, attr);
        if (rc) {
            rdma_destroy_ep(*out);
            *out = NULL;
        }
    }
    return rc;
}
void rdma_destroy_ep(struct rdma_cm_id *id) {
    event("cm_destroy");
    if (id->qp) ibv_destroy_qp(id->qp);
    if (id->send_cq) ibv_destroy_cq(id->send_cq);
    if (id->pd) ibv_dealloc_pd(id->pd);
    ibv_close_device(id->verbs);
    free(id->event);
    free(id);
}
int rdma_listen(struct rdma_cm_id *id, int backlog) {
    return id && backlog > 0 ? 0 : EINVAL;
}
int rdma_get_request(struct rdma_cm_id *listener, struct rdma_cm_id **out) {
    int rc = cm_id_create(out);
    if (rc) return rc;
    struct rdma_cm_event *request = (*out)->event;
    request->event = RDMA_CM_EVENT_CONNECT_REQUEST;
    request->listen_id = listener;
    request->param.conn.initiator_depth = 1;
    request->param.conn.responder_resources = 2;
    return 0;
}
static int cm_finish(struct rdma_cm_id *id) {
    struct rdma_cm_event *next = calloc(1, sizeof(*next));
    if (!next) return ENOMEM;
    next->id = is("cm_accept_foreign") ? id->event->listen_id : id;
    next->event = RDMA_CM_EVENT_ESTABLISHED;
    if (is("cm_accept_disconnected")) next->event = RDMA_CM_EVENT_DISCONNECTED;
    if (is("cm_accept_removed")) next->event = RDMA_CM_EVENT_DEVICE_REMOVAL;
    if (is("cm_accept_status")) next->status = EIO;
    if (is("cm_accept_missing")) {
        free(next);
        next = NULL;
    }
    free(id->event);
    id->event = next;
    return 0;
}
int rdma_accept(struct rdma_cm_id *id, struct rdma_conn_param *p) {
    if (!id->event || id->event->event != RDMA_CM_EVENT_CONNECT_REQUEST) return EINVAL;
    if (id->qp ? p != NULL : !p || !find_qp(p->qp_num)) return EINVAL;
    if (event("cm_accept")) return ECONNREFUSED;
    return cm_finish(id);
}
int rdma_create_qp(struct rdma_cm_id *id, struct ibv_pd *pd, struct ibv_qp_init_attr *a) {
    if (pd || id->qp || !a) return EINVAL;
    id->pd = ibv_alloc_pd(id->verbs);
    if (!id->pd) return ENOMEM;
    id->send_cq = ibv_create_cq(id->verbs, 2, NULL, NULL, 0);
    if (!id->send_cq) return ENOMEM;
    id->recv_cq = id->send_cq;
    a->send_cq = id->send_cq;
    a->recv_cq = id->recv_cq;
    id->qp = ibv_create_qp(id->pd, a);
    return id->qp ? 0 : ENOMEM;
}
__be16 rdma_get_src_port(struct rdma_cm_id *id) { (void)id; return 0; }
int rdma_connect(struct rdma_cm_id *id, struct rdma_conn_param *p) {
    if (id->qp ? p != NULL : !p || !find_qp(p->qp_num)) return EINVAL;
    if (event("cm_connect")) return ECONNREFUSED;
    if (id->qp) return cm_finish(id);
    id->event->event = RDMA_CM_EVENT_CONNECT_RESPONSE;
    id->event->param.conn.initiator_depth = 1;
    id->event->param.conn.responder_resources = 2;
    return 0;
}
int rdma_establish(struct rdma_cm_id *id) { (void)id;return event("cm_establish") ? EIO : 0; }
int rdma_init_qp_attr(struct rdma_cm_id *id,struct ibv_qp_attr *a,int *mask) {
    switch (a->qp_state) {
    case IBV_QPS_INIT:
        a->port_num = id->port_num;
        *mask = IBV_QP_STATE|IBV_QP_PKEY_INDEX|IBV_QP_PORT|IBV_QP_ACCESS_FLAGS;
        break;
    case IBV_QPS_RTR:
        a->dest_qp_num=0x4321;
        a->rq_psn=0x345; a->path_mtu=IBV_MTU_1024;
        a->ah_attr.port_num=1; a->ah_attr.is_global=1; a->ah_attr.grh.hop_limit=64;
        a->ah_attr.grh.sgid_index=is("cm_other_gid")?0:1;
        a->ah_attr.grh.dgid.raw[15]=7;
        *mask=IBV_QP_STATE|IBV_QP_AV|IBV_QP_PATH_MTU|IBV_QP_DEST_QPN|IBV_QP_RQ_PSN|IBV_QP_MAX_DEST_RD_ATOMIC|IBV_QP_MIN_RNR_TIMER;
        break;
    case IBV_QPS_RTS:
        a->sq_psn=0x567;
        *mask=IBV_QP_STATE|IBV_QP_TIMEOUT|IBV_QP_RETRY_CNT|IBV_QP_RNR_RETRY|IBV_QP_SQ_PSN|IBV_QP_MAX_QP_RD_ATOMIC;
        break;
    default: return EINVAL;
    }
    return 0;
}
