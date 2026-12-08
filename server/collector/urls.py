from django.contrib.auth import views as auth_views
from django.urls import path

from . import api, views
from .forms import LimitedAuthenticationForm

urlpatterns = [
    path("api/events/", api.events),
    path("api/chunks/", api.chunks),
    path("api/heartbeat/", api.heartbeat),
    path("", views.index, name="index"),
    path("files/<int:node_id>/", views.file_detail, name="file"),
    path("files/<int:node_id>/rollback/", views.rollback, name="rollback"),
    path("versions/<int:version_id>/download/", views.download, name="download"),
    path("login/", auth_views.LoginView.as_view(authentication_form=LimitedAuthenticationForm), name="login"),
    path("logout/", auth_views.LogoutView.as_view(next_page="login"), name="logout"),
]
