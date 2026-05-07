CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
