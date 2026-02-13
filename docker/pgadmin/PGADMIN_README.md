# pgAdmin Setup Guide

## 📋 What Was Added

- **pgAdmin 4** on port `5050`
- Automatic PostgreSQL server configuration
- Data persistence with dedicated volume

## 🚀 Quick Start

### 1. Create directory structure

```bash
# From project root
mkdir -p docker/pgadmin
```

### 2. Copy configuration file

```bash
# Copy servers.json to the correct directory
cp servers.json docker/pgadmin/servers.json
```

### 3. Create .env file (optional)

```bash
# In project root
cat > .env << 'EOF'
POSTGRES_PASSWORD=pipeline_dev_password
PGADMIN_EMAIL=admin@pipeline.local
PGADMIN_PASSWORD=admin
EOF
```

### 4. Start services

```bash
cd docker
docker compose up -d pgadmin
```

## 🌐 Access pgAdmin

1. Open your browser at: **http://localhost:5050**

2. Login credentials:
   - **Email**: `admin@pipeline.local`
   - **Password**: `admin`

3. PostgreSQL server is pre-configured:
   - **Name**: Pipeline PostgreSQL
   - **Host**: postgres
   - **Port**: 5432
   - **Database**: pipeline
   - **User**: pipeline
   - **Password**: `pipeline_dev_password` (will be asked on first connection)

## 📊 Explore Your Data

Once inside pgAdmin:

```
Pipeline PostgreSQL
└── Databases
    └── pipeline
        └── Schemas
            └── public
                └── Tables
                    ├── raw_transactions_staging
                    └── ingestion_metadata
```

## 🔧 Useful Queries

### View all transactions
```sql
SELECT * FROM raw_transactions_staging LIMIT 100;
```

### Count records by date
```sql
SELECT 
    DATE(transaction_timestamp) as date,
    COUNT(*) as total_transactions,
    SUM(amount) as total_amount
FROM raw_transactions_staging
GROUP BY DATE(transaction_timestamp)
ORDER BY date DESC;
```

### View ingestion metadata
```sql
SELECT 
    batch_id,
    source_file,
    rows_loaded,
    ingestion_timestamp,
    status
FROM ingestion_metadata
ORDER BY ingestion_timestamp DESC;
```

### Find suspicious transactions
```sql
SELECT 
    transaction_id,
    user_id,
    amount,
    transaction_timestamp,
    merchant_name
FROM raw_transactions_staging
WHERE amount > 10000
ORDER BY amount DESC
LIMIT 50;
```

## 🛠️ Useful Commands

### View pgAdmin logs
```bash
docker compose logs -f pgadmin
```

### Restart pgAdmin
```bash
docker compose restart pgadmin
```

### Remove pgAdmin volume (full reset)
```bash
docker compose down
docker volume rm pipeline_pgadmin_data
docker compose up -d pgadmin
```

### Backup pgAdmin configuration
```bash
docker compose exec pgadmin tar czf /tmp/pgadmin-backup.tar.gz /var/lib/pgadmin
docker compose cp pgadmin:/tmp/pgadmin-backup.tar.gz ./pgadmin-backup.tar.gz
```

## 🔐 Security

### For production, change credentials:

```bash
# In .env
PGADMIN_EMAIL=your-email@company.com
PGADMIN_PASSWORD=SecurePassword123!
POSTGRES_PASSWORD=AnotherSecurePassword456!
```

### Add additional users in pgAdmin:

1. Click "File" → "Preferences"
2. "User Management" → "Add User"
3. Configure email and password

## 📝 File Structure

```
project/
├── docker/
│   ├── docker-compose.yml       # Updated main file
│   └── pgadmin/
│       └── servers.json         # Server configuration
├── .env                         # Environment variables (don't commit)
└── .env.example                 # .env template
```

## 🐛 Troubleshooting

### pgAdmin won't start
```bash
# View logs
docker compose logs pgadmin

# Check volume permissions
docker compose down
docker volume rm pipeline_pgadmin_data
docker compose up -d pgadmin
```

### Can't connect to PostgreSQL server
```bash
# Verify postgres is running
docker compose ps postgres

# Test connection from command line
docker compose exec postgres psql -U pipeline -d pipeline -c "SELECT version();"

# Verify they're on the same network
docker network inspect pipeline_pipeline-network
```

### Forgot pgAdmin password
```bash
# Reset configuration
docker compose down
docker volume rm pipeline_pgadmin_data
docker compose up -d pgadmin
```

## 🎯 Port Map

| Service        | Port | URL                     |
|----------------|------|-------------------------|
| PostgreSQL     | 5432 | localhost:5432          |
| **pgAdmin**    | **5050** | **http://localhost:5050** |
| Spark Master   | 8080 | http://localhost:8080   |
| Spark Worker   | 8081 | http://localhost:8081   |
| Kestra         | 8082 | http://localhost:8082   |

## 💡 Tips

1. **Save frequent queries**: In pgAdmin, use "Query Tool" → "Save Query" to save your favorite queries

2. **Export/Import data**: Right-click on table → "Import/Export" to load/download CSVs

3. **Visualize execution plans**: In Query Tool, click "Explain" → "Explain Analyze" to optimize queries

4. **Monitor active queries**:
   ```sql
   SELECT 
       pid,
       usename,
       application_name,
       state,
       query,
       query_start
   FROM pg_stat_activity
   WHERE state != 'idle'
   ORDER BY query_start;
   ```

5. **View table sizes**:
   ```sql
   SELECT 
       schemaname,
       tablename,
       pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size
   FROM pg_tables
   WHERE schemaname = 'public'
   ORDER BY pg_total_relation_size(schemaname||'.'||tablename) DESC;
   ```

## 🎓 Common Tasks

### Create a new query
1. Expand "Pipeline PostgreSQL" → "Databases" → "pipeline"
2. Right-click on database → "Query Tool"
3. Write your SQL query
4. Press F5 or click ▶️ to execute

### View table structure
1. Navigate to "Tables" → "raw_transactions_staging"
2. Right-click → "Properties" → "Columns" tab
3. See all columns, types, and constraints

### Export query results
1. Execute your query
2. In results pane, click "Download as CSV" icon
3. Choose location to save

### Create visualizations
1. Execute a query with numeric results
2. Click "Graph" tab in results pane
3. Configure chart type (Line, Bar, Pie)
4. Customize axes and labels

### Backup a table
1. Right-click on table
2. Select "Backup..."
3. Choose format (Plain, Custom, Tar)
4. Click "Backup"

### Restore from backup
1. Right-click on database
2. Select "Restore..."
3. Choose backup file
4. Click "Restore"

## 🔍 Advanced Features

### Dashboard
- View real-time database statistics
- Monitor active sessions
- Track locks and blocks
- View transaction rate

### Query History
- Access all previously executed queries
- Filter by date, user, or database
- Re-run queries with one click
- Export query history

### ERD Tool (Entity Relationship Diagram)
- Visualize table relationships
- Auto-generate diagrams from schema
- Export as PNG or SVG
- Useful for documentation

### Maintenance
- VACUUM tables
- ANALYZE statistics
- REINDEX operations
- Scheduled maintenance jobs

## 📚 Additional Resources

- [pgAdmin Documentation](https://www.pgadmin.org/docs/)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)
- [SQL Tutorial](https://www.postgresql.org/docs/current/tutorial-sql.html)

## 🆘 Support

If you encounter issues:

1. Check pgAdmin logs: `docker compose logs pgadmin`
2. Verify PostgreSQL is healthy: `docker compose ps postgres`
3. Test direct connection: `docker compose exec postgres psql -U pipeline -d pipeline`
4. Check network connectivity: `docker network inspect pipeline_pipeline-network`

For more help, consult the pgAdmin documentation or PostgreSQL community forums.
