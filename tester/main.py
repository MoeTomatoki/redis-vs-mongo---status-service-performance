import time
import json
import os
import random
from datetime import datetime, timedelta
from pymongo import MongoClient
import redis

class AdvancedStatusTester:
    def __init__(self):
        self.mongo_url = os.getenv('MONGO_URL', 'mongodb://localhost:27017')
        self.redis_url = os.getenv('REDIS_URL', 'redis://localhost:6379')
        
        print(f"🔗 Подключаемся к MongoDB: {self.mongo_url}")
        print(f"🔗 Подключаемся к Redis: {self.redis_url}")
        
        # Подключаемся к базам - упрощаем для standalone MongoDB
        self.mongo_client = MongoClient(self.mongo_url)
        self.db = self.mongo_client['status_db']
        self.users = self.db.users
        self.friendships = self.db.friendships
        
        self.redis_client = redis.Redis.from_url(self.redis_url, decode_responses=True)
        
        # Оптимизированные структуры Redis для тестов
        self.redis_optimized = redis.Redis.from_url(self.redis_url, decode_responses=True)
        
        # Метрики
        self.metrics = {
            "status_update_latency": [],
            "status_read_throughput": [],
            "friends_status_check": [],
            "online_users_check": [],
            "consistency_checks": [],
            "cap_behavior": [],
            "hybrid_performance": [],
            "business_scenarios": [],
            "pacelc_analysis": []
        }
        
        # Конфигурация
        self.total_users = 50000
        self.active_users = 10000
        self.friends_per_user = 150

    def json_serialize(self, obj):
        """Вспомогательный метод для сериализации объектов в JSON"""
        if isinstance(obj, datetime):
            return obj.isoformat()
        raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")

    def generate_user_data(self, user_id):
        """Генерация данных пользователя"""
        statuses = ["online", "offline", "away", "busy", "invisible"]
        cities = ["Moscow", "St. Petersburg", "Novosibirsk", "Yekaterinburg", "Kazan", 
                 "Nizhny Novgorod", "Chelyabinsk", "Samara", "Omsk", "Rostov-on-Don"]
        
        return {
            "user_id": f"user_{user_id}",
            "username": f"user_{user_id}",
            "email": f"user_{user_id}@example.com",
            "status": random.choice(statuses),
            "last_seen": datetime.now() - timedelta(minutes=random.randint(0, 1440)),
            "city": random.choice(cities),
            "registration_date": datetime.now() - timedelta(days=random.randint(1, 3650)),
            "is_active": random.choice([True, True, True, False]),  # 75% активных
            "last_activity": datetime.now() - timedelta(minutes=random.randint(0, 10080))
        }

    def dataset_exists(self):
        """Проверяет, существует ли уже датасет"""
        users_count = self.users.count_documents({})
        friendships_count = self.friendships.count_documents({})
        
        has_data = users_count >= self.total_users * 0.9  # 90% данных достаточно
        print(f"📊 Проверка датасета: {users_count} пользователей, {friendships_count} отношений дружбы")
        
        return has_data

    def setup_databases(self):
        """Инициализация базы данных с большим датасетом"""
        print("🔄 Проверка существования датасета...")
        
        if self.dataset_exists():
            print("✅ Датсет уже существует, пропускаем генерацию")
            return
        
        print("🔄 Инициализация базы данных с 50K пользователями...")
        
        # Очищаем предыдущие данные только если нужно перегенерировать
        self.users.delete_many({})
        self.friendships.delete_many({})
        self.redis_client.flushdb()
        
        start_time = time.time()
        
        # Генерация пользователей пачками
        batch_size = 1000
        for i in range(0, self.total_users, batch_size):
            users_batch = []
            for j in range(i, min(i + batch_size, self.total_users)):
                users_batch.append(self.generate_user_data(j))
            
            self.users.insert_many(users_batch)
            
            # Прогресс
            if i % 10000 == 0:
                print(f"✅ Сгенерировано {i}/{self.total_users} пользователей")
        
        # Генерация отношений дружбы
        print("🔗 Генерация отношений дружбы...")
        friendships_batch = []
        for user_id in range(min(10000, self.total_users)):  # Для первых 10K пользователей
            # Каждый пользователь имеет случайное количество друзей
            num_friends = random.randint(50, 250)
            friends = random.sample(
                [f"user_{x}" for x in range(self.total_users) if x != user_id], 
                min(num_friends, self.total_users - 1)
            )
            
            friendships_batch.append({
                "user_id": f"user_{user_id}",
                "friends": friends,
                "friend_count": len(friends),
                "last_updated": datetime.now()
            })
            
            if len(friendships_batch) >= 500:
                self.friendships.insert_many(friendships_batch)
                friendships_batch = []
        
        if friendships_batch:
            self.friendships.insert_many(friendships_batch)
        
        # Кэширование в Redis
        print("📦 Кэширование данных в Redis...")
        pipeline = self.redis_client.pipeline()
        
        # Кэшируем статусы активных пользователей
        active_users = list(self.users.find({"is_active": True}).limit(20000))
        for user in active_users:
            pipeline.setex(
                f"user:{user['user_id']}:status",
                3600,  # TTL 1 час
                json.dumps({
                    "status": user["status"],
                    "last_seen": user["last_seen"].isoformat(),
                    "username": user["username"],
                    "city": user["city"]
                })
            )
        
        pipeline.execute()
        
        total_time = time.time() - start_time
        print(f"✅ База данных инициализирована с {self.total_users} пользователями за {total_time:.2f}с")

    def setup_optimized_redis_structures(self):
        """Настройка оптимизированных структур Redis"""
        print("🔄 Настройка оптимизированных структур Redis...")
        
        # Redis Set для онлайн пользователей (быстрый поиск)
        online_users = list(self.users.find(
            {"status": "online", "is_active": True}
        ).limit(5000))
        
        pipeline = self.redis_optimized.pipeline()
        for user in online_users:
            pipeline.sadd("online_users_set", user['user_id'])
        pipeline.execute()
        
        # Redis Sorted Set для последней активности
        for user in online_users:
            self.redis_optimized.zadd(
                "user_activity_sorted", 
                {user['user_id']: user['last_activity'].timestamp()}
            )
        
        print("✅ Оптимизированные структуры Redis настроены")

    def test_cap_behavior(self):
        """Тестирование CAP-поведения при разных сценариях"""
        print("🔬 Тестирование CAP-поведения...")
        
        results = {}
        
        # Тест 1: Доступность при "нагрузке"
        print("🧪 Тест доступности при высокой нагрузке...")
        
        # MongoDB - тестируем доступность записи
        successful_writes = 0
        total_writes = 100
        
        for i in range(total_writes):
            try:
                # Используем более простую операцию
                self.users.update_one(
                    {"user_id": f"user_{i % 1000}"},  # Ограничиваем диапазон
                    {"$set": {"cap_test": True}},
                    upsert=False  # Не создаем новые документы
                )
                successful_writes += 1
            except Exception as e:
                print(f"⚠️  MongoDB ошибка записи: {e}")
        
        mongo_availability = successful_writes / total_writes
        
        # Redis - тестируем доступность записи
        successful_writes = 0
        for i in range(total_writes):
            try:
                self.redis_client.setex(f"cap_test:{i}", 10, "test_value")  # Короткий TTL
                successful_writes += 1
            except Exception as e:
                print(f"⚠️  Redis ошибка записи: {e}")
        
        redis_availability = successful_writes / total_writes
        
        results['availability'] = {
            'mongo_availability': mongo_availability,
            'redis_availability': redis_availability,
            'mongo_successful_writes': successful_writes,
            'redis_successful_writes': successful_writes
        }
        
        # Тест 2: Согласованность чтения
        print("🧪 Тест согласованности данных...")
        
        # Используем строку вместо datetime для JSON
        test_data = {
            "test_field": "consistency_check", 
            "timestamp": datetime.now().isoformat()
        }
        
        # Записываем тестовые данные
        try:
            self.users.update_one(
                {"user_id": "test_user_consistency"},
                {"$set": test_data},
                upsert=True
            )
            mongo_write_success = True
        except:
            mongo_write_success = False
            
        try:
            self.redis_client.setex("consistency_test", 60, json.dumps(test_data))
            redis_write_success = True
        except:
            redis_write_success = False
        
        # Проверяем немедленное чтение
        mongo_read = self.users.find_one({"user_id": "test_user_consistency"})
        redis_read = self.redis_client.get("consistency_test")
        
        results['consistency'] = {
            'mongo_write_success': mongo_write_success,
            'redis_write_success': redis_write_success,
            'mongo_immediate_consistency': mongo_read is not None,
            'redis_immediate_consistency': redis_read is not None
        }
        
        # Тест 3: Partition Tolerance (эмуляция)
        print("🧪 Тест устойчивости к разделению (эмуляция)...")
        
        # Эмуляция временной недоступности MongoDB
        mongo_recovery_time = 0
        try:
            start = time.time()
            # Пытаемся работать когда "система восстанавливается"
            self.users.find_one({"user_id": "test_user"})
            mongo_recovery_time = time.time() - start
        except:
            mongo_recovery_time = -1  # Означает ошибку
        
        # Redis обычно более устойчив к временным проблемам
        redis_recovery_time = 0
        try:
            start = time.time()
            self.redis_client.ping()
            redis_recovery_time = time.time() - start
        except:
            redis_recovery_time = -1
        
        results['partition_tolerance'] = {
            'mongo_recovery_time_ms': mongo_recovery_time * 1000 if mongo_recovery_time > 0 else -1,
            'redis_recovery_time_ms': redis_recovery_time * 1000 if redis_recovery_time > 0 else -1
        }
        
        self.metrics["cap_behavior"].append(results)
        print(f"📊 MongoDB доступность: {mongo_availability:.1%} ({successful_writes}/{total_writes})")
        print(f"📊 Redis доступность: {redis_availability:.1%} ({successful_writes}/{total_writes})")
        return results

    def test_pacelc_tradeoffs(self):
        """Тестирование PACELC компромиссов: Latency vs Consistency"""
        print("⚖️ Тестирование PACELC компромиссов...")
        
        results = {}
        
        # Тест задержки для разных уровней согласованности в MongoDB
        print("📊 Тест MongoDB: задержка vs согласованность...")
        
        # Быстрое чтение (возможна устаревшая data)
        start = time.time()
        for i in range(100):
            user = self.users.find_one({"user_id": f"user_{i}"})
        mongo_fast_time = time.time() - start
        
        # Медленное чтение с гарантиями
        start = time.time()
        for i in range(100):
            # Эмуляция чтения с кворума
            time.sleep(0.001)  # Имитация задержки гарантированной согласованности
            user = self.users.find_one({"user_id": f"user_{i}"})
        mongo_slow_time = time.time() - start
        
        # Тест Redis: простые vs сложные операции
        print("📊 Тест Redis: простые vs сложные операции...")
        
        # Простые операции (низкая задержка)
        start = time.time()
        pipeline = self.redis_client.pipeline()
        for i in range(100):
            pipeline.get(f"user:user_{i}:status")
        pipeline.execute()
        redis_simple_time = time.time() - start
        
        # Сложные операции (высокая задержка)
        start = time.time()
        online_count = 0
        for key in self.redis_client.scan_iter("user:*:status", count=100):
            user_data = self.redis_client.get(key)
            if user_data:
                data = json.loads(user_data)
                if data.get("status") == "online":
                    online_count += 1
        redis_complex_time = time.time() - start
        
        results['pacelc_tradeoffs'] = {
            'mongo_fast_read_ms': mongo_fast_time * 10,  # на операцию в мс
            'mongo_slow_read_ms': mongo_slow_time * 10,
            'redis_simple_ops_ms': redis_simple_time * 10,
            'redis_complex_ops_ms': redis_complex_time,
            'consistency_latency_tradeoff_mongo': mongo_slow_time / mongo_fast_time,
            'complexity_latency_tradeoff_redis': redis_complex_time / redis_simple_time
        }
        
        self.metrics["pacelc_analysis"].append(results)
        print(f"📊 MongoDB: быстрое чтение {mongo_fast_time*10:.1f}мс, медленное {mongo_slow_time*10:.1f}мс")
        print(f"📊 Redis: простые операции {redis_simple_time*10:.1f}мс, сложные {redis_complex_time:.1f}с")
        return results

    def test_optimized_online_users_check(self):
        """Оптимизированный тест поиска онлайн пользователей"""
        print("🔍 Оптимизированный тест поиска онлайн пользователей...")
        
        # MongoDB - сложный запрос с агрегацией
        start = time.time()
        online_users_mongo = list(self.users.find({
            "status": "online",
            "last_activity": {"$gte": datetime.now() - timedelta(minutes=15)}
        }).limit(1000))
        mongo_time = time.time() - start
        
        # Redis НЕОПТИМИЗИРОВАННЫЙ (старый подход)
        start = time.time()
        online_count_slow = 0
        for key in self.redis_client.scan_iter("user:*:status", count=1000):
            user_data = self.redis_client.get(key)
            if user_data:
                data = json.loads(user_data)
                if data.get("status") == "online":
                    online_count_slow += 1
        redis_slow_time = time.time() - start
        
        # Redis ОПТИМИЗИРОВАННЫЙ (новый подход)
        start = time.time()
        online_users_fast = self.redis_optimized.smembers("online_users_set")
        redis_fast_time = time.time() - start
        
        result = {
            "mongo_time": round(mongo_time, 3),
            "redis_slow_time": round(redis_slow_time, 3),
            "redis_fast_time": round(redis_fast_time, 3),
            "online_users_mongo": len(online_users_mongo),
            "online_users_redis_slow": online_count_slow,
            "online_users_redis_fast": len(online_users_fast),
            "optimization_improvement": round(redis_slow_time / redis_fast_time, 2) if redis_fast_time > 0 else 0
        }
        
        self.metrics["online_users_check"].append(result)
        
        print(f"📊 MongoDB: {mongo_time:.3f}с (найдено {len(online_users_mongo)} онлайн)")
        print(f"📊 Redis (медленно): {redis_slow_time:.3f}с (найдено {online_count_slow} онлайн)")
        print(f"📊 Redis (быстро): {redis_fast_time:.3f}с (найдено {len(online_users_fast)} онлайн)")
        print(f"🚀 Ускорение Redis: в {result['optimization_improvement']} раз")
        
        return result

    def test_hybrid_approach(self):
        """Тестирование гибридного подхода"""
        print("\n=== ТЕСТ ГИБРИДНОГО ПОДХОДА ===")
        
        results = []
        
        # Сценарий: обновление статуса в обеих системах
        print("🧪 Гибридное обновление статуса...")
        
        for i in range(100):
            user_id = f"user_{random.randint(0, self.total_users - 1)}"
            new_status = random.choice(["online", "away", "busy"])
            
            start = time.time()
            
            # MongoDB - для персистентности и аналитики
            self.users.update_one(
                {"user_id": user_id},
                {"$set": {
                    "status": new_status,
                    "last_seen": datetime.now(),
                    "last_activity": datetime.now()
                }}
            )
            
            # Redis - для real-time доступа
            self.redis_client.setex(
                f"user:{user_id}:status",
                3600,
                json.dumps({
                    "status": new_status,
                    "last_seen": datetime.now().isoformat(),
                    "username": user_id
                })
            )
            
            # Redis оптимизированный - для быстрого поиска
            if new_status == "online":
                self.redis_optimized.sadd("online_users_set", user_id)
            else:
                self.redis_optimized.srem("online_users_set", user_id)
            
            hybrid_time = time.time() - start
            
            results.append({
                "operation": "status_update",
                "hybrid_time": hybrid_time,
                "user_id": user_id,
                "status": new_status
            })
        
        avg_hybrid_time = sum(r['hybrid_time'] for r in results) / len(results)
        
        hybrid_result = {
            "approach": "hybrid_mongo_redis",
            "avg_operation_time": avg_hybrid_time,
            "total_operations": len(results),
            "data_consistency": "eventual",
            "performance_characteristics": "fast_reads_consistent_writes"
        }
        
        self.metrics["hybrid_performance"].append(hybrid_result)
        
        print(f"📊 Гибридный подход: {avg_hybrid_time:.3f}с на операцию")
        print("💡 Преимущества: Быстрое чтение из Redis + надежная запись в MongoDB")
        
        return hybrid_result

    def test_business_scenarios(self):
        """Тестирование конкретных бизнес-сценариев"""
        print("\n=== ТЕСТИРОВАНИЕ БИЗНЕС-СЦЕНАРИЕВ ===")
        
        scenarios = {}
        
        # Сценарий 1: Чат-приложение (важна доступность)
        print("💬 Сценарий: Чат-приложение (Availability-critical)")
        
        start = time.time()
        chat_operations = 0
        for i in range(500):
            # Быстрая проверка статуса для показа "печатает..."
            user_id = f"user_{random.randint(0, 1000)}"
            status = self.redis_client.get(f"user:{user_id}:status")
            chat_operations += 1
            
            # Обновление статуса "печатает..."
            self.redis_client.setex(f"user:{user_id}:typing", 5, "true")
            chat_operations += 1
        
        chat_time = time.time() - start
        scenarios['chat_application'] = {
            'operations_per_sec': chat_operations / chat_time,
            'total_time': chat_time,
            'priority': 'availability',
            'suitable_db': 'redis',
            'characteristics': 'low_latency_high_throughput'
        }
        
        # Сценарий 2: Финансовый статус (важна консистентность)
        print("💰 Сценарий: Финансовый статус (Consistency-critical)")
        
        start = time.time()
        finance_operations = 0
        
        for i in range(100):
            user_id = f"user_{random.randint(0, 1000)}"
            
            # MongoDB atomic update для критичных данных
            result = self.users.update_one(
                {"user_id": user_id},
                {"$set": {
                    "premium_status": True, 
                    "balance": 100.0,
                    "last_financial_update": datetime.now()
                }},
                upsert=True  # Atomic операция
            )
            finance_operations += 1
            
            # Проверка данных
            user_data = self.users.find_one({"user_id": user_id})
            finance_operations += 1
            
            # Дополнительная проверка целостности данных
            if user_data:
                balance_ok = user_data.get('balance', 0) == 100.0
                premium_ok = user_data.get('premium_status', False) == True
                if not (balance_ok and premium_ok):
                    print(f"⚠️  Обнаружена несогласованность данных для {user_id}")
        
        finance_time = time.time() - start
        scenarios['financial_application'] = {
            'operations_per_sec': finance_operations / finance_time,
            'total_time': finance_time,
            'priority': 'consistency',
            'suitable_db': 'mongodb',
            'characteristics': 'atomic_operations_consistency'
        }
        
        # Сценарий 3: Социальная сеть (гибридный подход)
        print("👥 Сценарий: Социальная сеть (Hybrid-approach)")
        
        start = time.time()
        social_operations = 0
        
        for i in range(200):
            user_id = f"user_{random.randint(0, 1000)}"
            
            # Гибридный подход: быстрая запись в Redis + надежная в MongoDB
            # 1. Быстрое обновление в Redis для real-time
            self.redis_client.setex(
                f"user:{user_id}:online_status",
                300,
                json.dumps({
                    "status": "online",
                    "last_active": datetime.now().isoformat()
                })
            )
            social_operations += 1
            
            # 2. Надежное сохранение в MongoDB для персистентности
            self.users.update_one(
                {"user_id": user_id},
                {"$set": {
                    "last_online": datetime.now(),
                    "activity_count": random.randint(1, 1000)
                }}
            )
            social_operations += 1
            
            # 3. Быстрое чтение из Redis для UI
            online_data = self.redis_client.get(f"user:{user_id}:online_status")
            social_operations += 1
        
        social_time = time.time() - start
        scenarios['social_application'] = {
            'operations_per_sec': social_operations / social_time,
            'total_time': social_time,
            'priority': 'hybrid',
            'suitable_db': 'both',
            'characteristics': 'real_time_with_persistence'
        }
        
        print(f"📊 Чат-приложение: {scenarios['chat_application']['operations_per_sec']:.1f} оп/сек")
        print(f"📊 Финансовое приложение: {scenarios['financial_application']['operations_per_sec']:.1f} оп/сек")
        print(f"📊 Социальная сеть: {scenarios['social_application']['operations_per_sec']:.1f} оп/сек")
        
        self.metrics["business_scenarios"].append(scenarios)
        return scenarios

    def test_mass_status_updates(self, num_updates=10000):
        """Тест массового обновления статусов"""
        print(f"🧪 Тест массового обновления {num_updates} статусов...")
        
        # MongoDB массовое обновление
        start = time.time()
        for i in range(num_updates):
            user_id = f"user_{random.randint(0, self.total_users - 1)}"
            new_status = random.choice(["online", "away", "busy"])
            
            self.users.update_one(
                {"user_id": user_id},
                {"$set": {
                    "status": new_status,
                    "last_seen": datetime.now(),
                    "last_activity": datetime.now()
                }}
            )
        mongo_time = time.time() - start
        
        # Redis массовое обновление
        start = time.time()
        pipeline = self.redis_client.pipeline()
        for i in range(num_updates):
            user_id = f"user_{random.randint(0, self.total_users - 1)}"
            new_status = random.choice(["online", "away", "busy"])
            pipeline.setex(
                f"user:{user_id}:status",
                3600,
                json.dumps({
                    "status": new_status,
                    "last_seen": datetime.now().isoformat(),
                    "username": user_id,
                    "city": "Unknown"
                })
            )
        pipeline.execute()
        redis_time = time.time() - start
        
        result = {
            "mongo_time": round(mongo_time, 3),
            "redis_time": round(redis_time, 3),
            "num_updates": num_updates,
            "mongo_ops_per_sec": round(num_updates / mongo_time, 2),
            "redis_ops_per_sec": round(num_updates / redis_time, 2)
        }
        
        self.metrics["status_update_latency"].append(result)
        
        print(f"📊 MongoDB: {mongo_time:.3f}с ({result['mongo_ops_per_sec']} оп/сек)")
        print(f"📊 Redis: {redis_time:.3f}с ({result['redis_ops_per_sec']} оп/сек)")
        return result

    def test_friends_status_check(self, num_checks=1000):
        """Тест проверки статусов друзей"""
        print(f"👥 Тест проверки статусов друзей ({num_checks} проверок)...")
        
        start = time.time()
        
        for check in range(num_checks):
            # Берем случайного пользователя с друзьями
            random_user = self.friendships.aggregate([{"$sample": {"size": 1}}]).next()
            friends = random_user["friends"][:100]  # Берем первых 100 друзей
            
            # MongoDB - один запрос для всех друзей
            friends_status = list(self.users.find(
                {"user_id": {"$in": friends}},
                {"status": 1, "username": 1, "last_seen": 1}
            ))
        
        mongo_time = time.time() - start
        
        start = time.time()
        
        for check in range(num_checks):
            random_user = self.friendships.aggregate([{"$sample": {"size": 1}}]).next()
            friends = random_user["friends"][:100]
            
            # Redis - multiple GET
            pipeline = self.redis_client.pipeline()
            for friend in friends:
                pipeline.get(f"user:{friend}:status")
            friends_status = pipeline.execute()
        
        redis_time = time.time() - start
        
        result = {
            "mongo_time": round(mongo_time, 3),
            "redis_time": round(redis_time, 3),
            "num_checks": num_checks,
            "friends_per_check": 100,
            "mongo_checks_per_sec": round(num_checks / mongo_time, 2),
            "redis_checks_per_sec": round(num_checks / redis_time, 2)
        }
        
        self.metrics["friends_status_check"].append(result)
        
        print(f"📊 MongoDB: {mongo_time:.3f}с ({result['mongo_checks_per_sec']} проверок/сек)")
        print(f"📊 Redis: {redis_time:.3f}с ({result['redis_checks_per_sec']} проверок/сек)")
        return result

    def save_results(self):
        """Сохранение результатов тестов"""
        print("💾 Сохранение результатов...")
        
        # Создаем папку для результатов
        os.makedirs('/app/results', exist_ok=True)
        
        # Сохраняем метрики в JSON с кастомной сериализацией
        with open('/app/results/metrics.json', 'w') as f:
            json.dump(self.metrics, f, indent=2, default=self.json_serialize)
        
        # Сохраняем простой текстовый отчет
        with open('/app/results/report.txt', 'w') as f:
            f.write("=== РЕЗУЛЬТАТЫ РАСШИРЕННОГО ТЕСТИРОВАНИЯ CAP/PACELC ===\n\n")
            f.write(f"Всего пользователей в системе: {self.total_users}\n")
            f.write(f"Активных пользователей: {self.active_users}\n\n")
            
            # Анализ производительности
            f.write("📊 АНАЛИЗ ПРОИЗВОДИТЕЛЬНОСТИ:\n")
            if self.metrics["status_update_latency"]:
                test = self.metrics["status_update_latency"][0]
                f.write(f"• Обновление статусов: MongoDB {test['mongo_ops_per_sec']} оп/сек, Redis {test['redis_ops_per_sec']} оп/сек\n")
            
            if self.metrics["friends_status_check"]:
                test = self.metrics["friends_status_check"][0]
                f.write(f"• Проверка друзей: MongoDB {test['mongo_checks_per_sec']} оп/сек, Redis {test['redis_checks_per_sec']} оп/сек\n")
            
            # CAP анализ
            f.write("\n🔬 CAP АНАЛИЗ:\n")
            if self.metrics["cap_behavior"]:
                cap = self.metrics["cap_behavior"][0]
                if 'availability' in cap:
                    f.write(f"• MongoDB доступность: {cap['availability']['mongo_availability']:.1%}\n")
                    f.write(f"• Redis доступность: {cap['availability']['redis_availability']:.1%}\n")
            
            # Оптимизации
            f.write("\n🚀 ОПТИМИЗАЦИИ:\n")
            if self.metrics["online_users_check"]:
                online = self.metrics["online_users_check"][0]
                if 'optimization_improvement' in online:
                    f.write(f"• Ускорение Redis поиска: в {online['optimization_improvement']} раз\n")
            
            # Рекомендации
            f.write("\n💡 АРХИТЕКТУРНЫЕ РЕКОМЕНДАЦИИ:\n")
            f.write("• Real-time статусы: Redis (быстро, доступно)\n")
            f.write("• Критичные данные: MongoDB (надежно, консистентно)\n")
            f.write("• Гибридный подход: Redis для чтения + MongoDB для записи\n")
        
        print("✅ Результаты сохранены в /app/results/")

    def run_advanced_tests(self):
        """Запуск расширенных тестов CAP/PACELC"""
        print("🚀 ЗАПУСК РАСШИРЕННЫХ ТЕСТОВ CAP/PACELC...")
        
        # Базовая настройка
        self.setup_databases()
        self.setup_optimized_redis_structures()
        
        # Показываем статистику датасета
        users_count = self.users.count_documents({})
        friendships_count = self.friendships.count_documents({})
        redis_keys = self.redis_client.dbsize()
        
        print(f"📊 Статистика датасета:")
        print(f"   • Пользователей в MongoDB: {users_count}")
        print(f"   • Отношений дружбы: {friendships_count}")
        print(f"   • Ключей в Redis: {redis_keys}")
        
        # Базовые тесты производительности
        print("\n=== БАЗОВЫЕ ТЕСТЫ ПРОИЗВОДИТЕЛЬНОСТИ ===")
        self.test_mass_status_updates(5000)
        self.test_friends_status_check(500)
        
        # Расширенные тесты CAP/PACELC
        print("\n=== ТЕСТЫ CAP/PACELC ===")
        self.test_cap_behavior()
        self.test_pacelc_tradeoffs()
        self.test_optimized_online_users_check()
        self.test_hybrid_approach()
        self.test_business_scenarios()
        
        self.save_results()
        self.print_advanced_summary()
        print("\n🎉 Все расширенные тесты завершены!")

    def print_advanced_summary(self):
        """Печать расширенной сводки"""
        print("\n" + "="*70)
        print("🎯 РАСШИРЕННАЯ СВОДКА РЕЗУЛЬТАТОВ (CAP/PACELC АНАЛИЗ)")
        print("="*70)
        
        # Анализ CAP характеристик
        print("\n🔬 CAP АНАЛИЗ:")
        cap_results = self.metrics["cap_behavior"][0] if self.metrics["cap_behavior"] else {}
        
        if cap_results.get('availability'):
            avail = cap_results['availability']
            print(f"   • MongoDB доступность: {avail['mongo_availability']:.1%}")
            print(f"   • Redis доступность: {avail['redis_availability']:.1%}")
        
        # Анализ PACELC
        pacelc_results = self.metrics["pacelc_analysis"][0] if self.metrics["pacelc_analysis"] else {}
        if pacelc_results.get('pacelc_tradeoffs'):
            tradeoffs = pacelc_results['pacelc_tradeoffs']
            print(f"\n⚖️ PACELC АНАЛИЗ:")
            print(f"   • MongoDB: задержка за согласованность x{tradeoffs['consistency_latency_tradeoff_mongo']:.1f}")
            print(f"   • Redis: сложность увеличивает задержку x{tradeoffs['complexity_latency_tradeoff_redis']:.1f}")
        
        # Анализ оптимизаций
        online_results = self.metrics["online_users_check"][0] if self.metrics["online_users_check"] else {}
        if online_results.get('optimization_improvement'):
            print(f"\n🚀 ОПТИМИЗАЦИЯ REDIS:")
            print(f"   • Ускорение поиска: в {online_results['optimization_improvement']} раз")
        
        # Рекомендации по архитектуре
        print("\n💡 АРХИТЕКТУРНЫЕ РЕКОМЕНДАЦИИ:")
        print("   • Real-time статусы: Redis (оптимизированные структуры)")
        print("   • Критичные данные: MongoDB (надежно, консистентно)")
        print("   • Гибридный подход: Redis для чтения + MongoDB для записи")
        print("   • CAP выбор: Availability (Redis) vs Consistency (MongoDB)")

if __name__ == "__main__":
    tester = AdvancedStatusTester()
    tester.run_advanced_tests()
