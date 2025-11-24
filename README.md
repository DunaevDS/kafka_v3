                                                            TASK 1
                                            Настройка Debezium Connector для PostgreSQL

1) устанавливаем сервисы 
    docker compose up -d

2) подрубаем коннектор
    curl.exe -X POST -H 'Content-Type: application/json' --data "@confluent-hub-components/postgres/config/connector.json" http://localhost:8083/connectors

    Ответ:
{"name":"pg-connector","config":{"connector.class":"io.debezium.connector.postgresql.PostgresConnector","database.hostname":"postgres",
"database.port":"5432","database.user":"postgres-user","database.password":"postgres-pw","database.dbname":"customers",
"database.server.name":"postgres-server","plugin.name":"pgoutput","slot.name":"customers","publication.name":"dbz_publication",
"table.include.list":"public.users,public.orders","transforms":"unwrap","transforms.unwrap.type":"io.debezium.transforms.ExtractNewRecordState",
"transforms.unwrap.drop.tombstones":"false","transforms.unwrap.delete.handling.mode":"rewrite","topic.prefix":"customers",
"topic.creation.enable":"true","topic.creation.default.replication.factor":"1","topic.creation.default.partitions":"1",
"name":"pg-connector"},"tasks":[],"type":"source"}


3) подрубаемся к стандартной бд
    docker exec -it postgres psql -h 127.0.0.1 -U postgres-user -d customers 
    
3) проверили что есть базовые схемы
    \l
  
 Name    |     Owner     | Encoding | Locale Provider |  Collate   |   Ctype    | ICU Locale | ICU Rules |          Access privileges          
 -----------+---------------+----------+-----------------+------------+------------+------------+-----------+-------------------------------------
 customers | postgres-user | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           |
 postgres  | postgres-user | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           |
 template0 | postgres-user | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | =c/"postgres-user"                 +
 |               |          |                 |            |            |            |           | "postgres-user"=CTc/"postgres-user"
 template1 | postgres-user | UTF8     | libc            | en_US.utf8 | en_US.utf8 |            |           | =c/"postgres-user"                 +
 |               |          |                 |            |            |            |           | "postgres-user"=CTc/"postgres-user"
 (4 rows)

 проверили что нет созданных таблиц
    \dt
 
4) создаем таблицы из скриптов в scripts.sql в корне и проверяем снова через \dt

    customers=# \dt
    List of relations                       
    Schema |  Name  | Type  |     Owner                       
    --------+--------+-------+---------------
    public | orders | table | postgres-user
    public | users  | table | postgres-user                
    (2 rows)  

5) Посмотрим каие у нас есть слоты репликации. Должен быть один customers и active = true
   docker exec -it postgres psql -U postgres-user -d customers -c "SELECT * FROM pg_replication_slots;" 

    Ответ:
   slot_name |  plugin  | slot_type | datoid | database  | temporary | active | active_pid | xmin | catalog_xmin | restart_lsn | confirmed_flush_lsn | wal_status | safe_wal_size | two_phase | conflicting
   -----------+----------+-----------+--------+-----------+-----------+--------+------------+------+--------------+-------------+---------------------+------------+---------------+-----------+-------------
   customers | pgoutput | logical   |  16384 | customers | f         | t      |        270 |      |          746 | 0/1A1C588   | 0/1A4FC78           | reserved   |               | f         | f
   (1 row)

6) Перейдем в контейнер с первой кафкой
   docker exec -it kafka_v3-kafka-0-1 bash  

7) Проверяем топики
   /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

   Видим что есть orders и users кроме стандартных
   customers.public.orders
   customers.public.users

8) Читаем сообщения
   /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic customers.public.users --from-beginning

   Вывод:
   "schema":{"type":"struct","fields":[{"type":"int32","optional":false,"default":0,"field":"id"},{"type":"string","optional":true,"field":"name"},{"type":"string","optional":true,"field":"email"},{"type":"int64","optional":true,"name":"io.debezium.time.MicroTimestamp","version":1,"default":0,"field":"created_at"},{"type":"string","optional":true,"field":"__deleted"}],"optional":false,"name":"customers.public.users.Value"},"payload":{"id":1,"name":"Andy","email":"Andy@fmal.fom","created_at":1763911118620606,"__deleted":"false"}}
   {"schema":{"type":"struct","fields":[{"type":"int32","optional":false,"default":0,"field":"id"},{"type":"string","optional":true,"field":"name"},{"type":"string","optional":true,"field":"email"},{"type":"int64","optional":true,"name":"io.debezium.time.MicroTimestamp","version":1,"default":0,"field":"created_at"},{"type":"string","optional":true,"field":"__deleted"}],"optional":false,"name":"customers.public.users.Value"},"payload":{"id":2,"name":"Dail","email":"Dail@fmail.fom","created_at":1763911118620606,"__deleted":"false"}}
   {"schema":{"type":"struct","fields":[{"type":"int32","optional":false,"default":0,"field":"id"},{"type":"string","optional":true,"field":"name"},{"type":"string","optional" :true,"field":"email"},{"type":"int64","optional":true,"name":"io.debezium.time.MicroTimestamp","version":1,"default":0,"field":"created_at"},{"type":"string","optional":true,"field":"__deleted"}],"optional":false,"name":"customers.public.users.Value"},"payload":{"id":3,"name":"Lora","email":"Lora@fmail.fom","created_at":1763911118620606,"__deleted":"false"}}
                                                               
                                                                 TASK 2
                                                        Мониторинг и анализ метрик

1) Для Прометеуса скачан jmx_prometheus_javaagent. Проверяем метрики
   curl http://localhost:9876/metrics

2) Grafana скачана и настроена. После того как запустим докер компоуз посмотрим по логам что все с графаной в порядке
   docker-compose logs grafana