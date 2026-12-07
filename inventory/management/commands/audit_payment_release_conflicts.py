import json

from django.core.management.base import BaseCommand, CommandError
from django.core.serializers.json import DjangoJSONEncoder
from django.db import DEFAULT_DB_ALIAS, connections

from inventory.coordination import InventoryPaused
from payments.conflict_audit import audit_payment_release_conflicts


class Command(BaseCommand):
    help = "Report historical payment and release conflicts without changing PostgreSQL or Redis."

    def add_arguments(self, parser):
        parser.add_argument("--database", choices=list(connections), default=DEFAULT_DB_ALIAS)

    def handle(self, *args, **options):
        try:
            report = audit_payment_release_conflicts(using=options["database"])
        except InventoryPaused:
            raise CommandError("Could not acquire the exclusive inventory audit lock") from None
        self.stdout.write(json.dumps(report, cls=DjangoJSONEncoder))
