SELECT cron.schedule('cert-scan', '* * * * *', 'worker:///cert/scan');
