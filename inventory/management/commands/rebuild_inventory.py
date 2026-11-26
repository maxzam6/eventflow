import json

from django.core.management.base import BaseCommand, CommandError
from redis.exceptions import RedisError

from inventory.coordination import InventoryPaused
from inventory.recovery import RecoveryError, rebuild_inventory


class Command(BaseCommand):
    help = "Validate the inventory recovery plan or rebuild its Redis namespace with --confirm."

    def add_arguments(self, parser):
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--check", action="store_true", help="Validate and report without writes (default).")
        mode.add_argument("--confirm", action="store_true", help="Pause inventory, apply and verify the rebuild.")

    def handle(self, *args, **options):
        try:
            report = rebuild_inventory(confirm=options["confirm"])
        except (RecoveryError, InventoryPaused) as error:
            raise CommandError(str(error)) from None
        except (RedisError, ValueError, KeyError, TypeError):
            raise CommandError("Inventory recovery could not read, write or verify Redis state") from None
        report["mode"] = "rebuilt" if options["confirm"] else "check"
        self.stdout.write(json.dumps(report, sort_keys=True))
