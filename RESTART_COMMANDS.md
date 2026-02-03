# Quick Restart Commands

## For Isolated Version (Multiple Projects)

### Stop Everything:
```bash
cd C:\Users\shubh\Spa_Lab\Real-Time_Data_Anomaly_Detection
docker-compose -f docker-compose-isolated.yml down
```

### Start Everything:
```bash
cd C:\Users\shubh\Spa_Lab\Real-Time_Data_Anomaly_Detection
docker-compose -f docker-compose-isolated.yml up -d
```

### Or Combined (One Line):
```bash
cd C:\Users\shubh\Spa_Lab\Real-Time_Data_Anomaly_Detection; docker-compose -f docker-compose-isolated.yml down; docker-compose -f docker-compose-isolated.yml up -d
```

---

## For Standard Version (Single Project)

### Stop Everything:
```bash
cd C:\Users\shubh\Spa_Lab\Real-Time_Data_Anomaly_Detection
docker-compose down
```

### Start Everything:
```bash
cd C:\Users\shubh\Spa_Lab\Real-Time_Data_Anomaly_Detection
docker-compose up -d
```

### Or Combined (One Line):
```bash
cd C:\Users\shubh\Spa_Lab\Real-Time_Data_Anomaly_Detection; docker-compose down; docker-compose up -d
```

---

## Check Status:
```bash
docker-compose -f docker-compose-isolated.yml ps
```

## View Logs:
```bash
docker-compose -f docker-compose-isolated.yml logs -f
```

## Access URLs:
- **Dash App**: http://localhost:8051 (isolated) or http://localhost:8050 (standard)
- **Spark UI**: http://localhost:8081 (isolated) or http://localhost:8080 (standard)

