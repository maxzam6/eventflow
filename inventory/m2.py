from uuid import UUID

from django.conf import settings
from django.db import connections

from .models import InventoryM2Gate, M2_PROTOCOL
from .services import InventoryUnavailable, redis_client


def runtime_gate(using, generation=None, *, role=None, check_redis=False):
    if not (settings.PAYMENT_EMULATOR_ENABLED and settings.PAYMENT_M2_LOCAL):
        raise InventoryUnavailable("Local M2 execution is disabled")
    try:
        configured = UUID(settings.PAYMENT_M2_GENERATION)
    except (TypeError, ValueError, AttributeError) as exc:
        raise InventoryUnavailable("M2 generation is not configured") from exc
    if generation is not None and generation != configured:
        raise InventoryUnavailable("M2 generation does not match the original request")
    gate = InventoryM2Gate.objects.using(using).filter(pk=1, generation=configured).first()
    if gate is None:
        raise InventoryUnavailable("M2 generation is not registered")
    with connections[using].cursor() as cursor:
        cursor.execute("SELECT session_user, current_user")
        session, current = cursor.fetchone()
    allowed = {
        "create": (gate.writer_role,),
        "payment": (gate.payment_role,),
        "verify": (gate.verifier_role,),
        None: (gate.writer_role, gate.payment_role, gate.verifier_role),
    }
    if session != current or session not in allowed[role]:
        raise InventoryUnavailable("M2 operation requires a compatible database login")
    if check_redis:
        from redis.exceptions import RedisError

        try:
            with redis_client(settings.INVENTORY_REDIS_URL, settings.INVENTORY_REDIS_TIMEOUT, decode_responses=True) as redis:
                if redis.execute_command("ACL", "WHOAMI") != gate.redis_writer:
                    raise InventoryUnavailable("M2 inventory writer identity does not match the rollout")
        except RedisError as exc:
            raise InventoryUnavailable("M2 inventory writer is unavailable") from exc
    return gate


def new_request_cohort(using):
    if not settings.PAYMENT_M2_LOCAL:
        return {}
    gate = runtime_gate(using, role="create", check_redis=True)
    return {"payment_protocol": M2_PROTOCOL, "writer_generation": gate.generation} if gate.accepting else {}



def consumption_pending(reservation_id, using="default"):
    from payments.models import PaymentSuccessIntent

    return PaymentSuccessIntent.objects.using(using).filter(
        reservation_id=reservation_id, status=PaymentSuccessIntent.Status.DISPATCHING,
    ).exists()


def require_mutable_hold(reservation, using="default"):
    if reservation.payment_protocol == M2_PROTOCOL:
        if consumption_pending(reservation.pk, using):
            raise InventoryUnavailable("M2 consumption owns this reservation")
        runtime_gate(using, reservation.request.writer_generation, check_redis=True)
