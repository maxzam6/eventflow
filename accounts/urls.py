from django.contrib.auth.views import LoginView, LogoutView
from django.urls import path

from .views import SignUpView, current_session

app_name = "accounts"

urlpatterns = [
    path("session/", current_session, name="session"),
    path("signup/", SignUpView.as_view(), name="signup"),
    path("login/", LoginView.as_view(template_name="accounts/login.html"), name="login"),
    path("logout/", LogoutView.as_view(), name="logout"),
]
