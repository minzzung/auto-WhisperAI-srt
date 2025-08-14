$env:PYTHONPATH = "$PSScriptRoot\.."
celery -A app.tasks.celery_app worker -l info -P solo
