from django.contrib.auth.forms import UserCreationForm
from django.http import JsonResponse
from django.middleware.csrf import get_token
from django.urls import reverse_lazy
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_GET
from django.views.generic import FormView


class SignUpView(FormView):
    template_name = "accounts/signup.html"
    form_class = UserCreationForm
    success_url = reverse_lazy("accounts:login")

    def form_valid(self, form):
        form.save()
        return super().form_valid(form)


@never_cache
@require_GET
def current_session(request):
    if not request.user.is_authenticated:
        return JsonResponse({"code": "LOGIN_REQUIRED"}, status=403)
    return JsonResponse({"user_id": request.user.id, "csrf_token": get_token(request)})
