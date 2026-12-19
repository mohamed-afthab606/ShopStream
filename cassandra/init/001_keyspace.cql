CREATE KEYSPACE IF NOT EXISTS shopstream
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
