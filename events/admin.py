from django.contrib import admin

from .models import Event


@admin.register(Event)
class EventAdmin(admin.ModelAdmin):
    list_display = ("name", "slug", "is_published", "waiting_room_enabled")
    list_filter = ("is_published", "waiting_room_enabled")
    prepopulated_fields = {"slug": ("name",)}
