from itertools import islice

from django.db import migrations, models
from django.db.models import Count, Exists, OuterRef

from inventory.relation_checks import request_relation_error


def validate_existing_relations(apps, schema_editor):
    connection = schema_editor.connection
    requests_model = apps.get_model("inventory", "InventoryRequest")
    reservations_model = apps.get_model("inventory", "Reservation")
    requests = requests_model.objects.using(connection.alias)
    reservations = reservations_model.objects.using(connection.alias)

    # Keep the checked data stable until PostgreSQL has added the foreign key.
    tables = ", ".join(connection.ops.quote_name(model._meta.db_table) for model in (
        requests_model, reservations_model,
    ))
    with connection.cursor() as cursor:
        cursor.execute(f"LOCK TABLE {tables} IN SHARE ROW EXCLUSIVE MODE")

    orphan_ids = list(reservations.filter(
        ~Exists(requests.filter(pk=OuterRef("request_id"))),
    ).order_by("pk").values_list("pk", flat=True)[:5])
    if orphan_ids:
        raise RuntimeError(
            "Inventory request relation migration blocked. Orphan Reservation IDs: "
            + ", ".join(map(str, orphan_ids))
        )

    duplicates = list(reservations.order_by().values("request_id").annotate(
        total=Count("pk"),
    ).filter(total__gt=1).values_list("request_id", flat=True)[:5])
    if duplicates:
        raise RuntimeError(
            "Inventory request relation migration blocked. Duplicate request IDs: "
            + ", ".join(map(str, duplicates))
        )

    rows = requests.order_by("pk").iterator(chunk_size=500)
    problems = []
    while batch := list(islice(rows, 500)):
        by_request = {
            reservation.request_id: reservation
            for reservation in reservations.filter(request_id__in=[request.pk for request in batch])
        }
        for request in batch:
            reservation = by_request.get(request.pk)
            issue = request_relation_error(request, reservation)
            if issue:
                suffix = f", reservation {reservation.pk}" if reservation else ""
                problems.append(f"request {request.pk}{suffix}: {issue}")
                if len(problems) == 5:
                    break
        if len(problems) == 5:
            break
    if problems:
        raise RuntimeError("Inventory request relation migration blocked. " + " | ".join(problems))


class Migration(migrations.Migration):
    dependencies = [("inventory", "0002_inventory_recovery")]

    operations = [
        migrations.RunPython(validate_existing_relations, migrations.RunPython.noop),
        migrations.SeparateDatabaseAndState(
            state_operations=[
                migrations.AlterField(
                    model_name="reservation", name="request_id",
                    field=models.UUIDField(db_column="request_id", unique=True),
                ),
                migrations.RenameField(
                    model_name="reservation", old_name="request_id", new_name="request",
                ),
            ],
        ),
        migrations.AlterField(
            model_name="reservation",
            name="request",
            field=models.OneToOneField(
                db_column="request_id", on_delete=models.PROTECT, related_name="reservation",
                to="inventory.inventoryrequest",
            ),
        ),
    ]
