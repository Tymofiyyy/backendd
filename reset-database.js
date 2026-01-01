// reset-database.js - PRODUCTION-READY VERSION
const { Pool } = require('pg');
require('dotenv').config();

// ============ SECURITY: Validate required environment variables ============
const requiredEnvVars = ['DB_HOST', 'DB_PORT', 'DB_NAME', 'DB_USER', 'DB_PASSWORD'];
const missingEnvVars = requiredEnvVars.filter(v => !process.env[v]);

if (missingEnvVars.length > 0) {
  console.error('❌ Missing required environment variables:', missingEnvVars.join(', '));
  console.error('\n💡 Please set these variables in your .env file:');
  missingEnvVars.forEach(v => console.error(`   ${v}=your-value`));
  process.exit(1);
}

// ============ DATABASE CONNECTION (without fallbacks) ============
const pool = new Pool({
  user: process.env.DB_USER,
  host: process.env.DB_HOST,
  database: process.env.DB_NAME,
  password: process.env.DB_PASSWORD,
  port: parseInt(process.env.DB_PORT),
  max: 5,
  connectionTimeoutMillis: 5000,
});

async function resetDatabase() {
  const client = await pool.connect();
  
  try {
    console.log('🗑️  Видаляємо старі таблиці...');
    
    await client.query('DROP TABLE IF EXISTS energy_mode_history CASCADE');
    await client.query('DROP TABLE IF EXISTS energy_schedules CASCADE');
    await client.query('DROP TABLE IF EXISTS device_energy_modes CASCADE');
    await client.query('DROP TABLE IF EXISTS daily_energy CASCADE');
    await client.query('DROP TABLE IF EXISTS energy_data CASCADE');
    await client.query('DROP TABLE IF EXISTS device_history CASCADE');
    await client.query('DROP TABLE IF EXISTS user_devices CASCADE');
    await client.query('DROP TABLE IF EXISTS devices CASCADE');
    await client.query('DROP TABLE IF EXISTS users CASCADE');
    
    console.log('✅ Старі таблиці видалено');
    
    console.log('🏗️  Створюємо нові таблиці...');
    
    // Користувачі
    await client.query(`
      CREATE TABLE users (
        id SERIAL PRIMARY KEY,
        google_id VARCHAR(255) UNIQUE NOT NULL,
        email VARCHAR(255) UNIQUE NOT NULL,
        name VARCHAR(255),
        picture TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        last_login TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )
    `);
    console.log('✅ Таблиця users створена');
    
    // Пристрої
    await client.query(`
      CREATE TABLE devices (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255) UNIQUE NOT NULL,
        name VARCHAR(255),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )
    `);
    console.log('✅ Таблиця devices створена');
    
    // Зв'язок користувач-пристрій
    await client.query(`
      CREATE TABLE user_devices (
        id SERIAL PRIMARY KEY,
        user_id INTEGER REFERENCES users(id) ON DELETE CASCADE,
        device_id INTEGER REFERENCES devices(id) ON DELETE CASCADE,
        is_owner BOOLEAN DEFAULT false,
        added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(user_id, device_id)
      )
    `);
    console.log('✅ Таблиця user_devices створена');
    
    // Історія пристроїв
    await client.query(`
      CREATE TABLE device_history (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255),
        relay_state BOOLEAN,
        wifi_rssi INTEGER,
        uptime INTEGER,
        free_heap INTEGER,
        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )
    `);
    console.log('✅ Таблиця device_history створена');
    
    // Енергетичні дані
    await client.query(`
      CREATE TABLE energy_data (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255) NOT NULL,
        power_kw DECIMAL(10,3) NOT NULL DEFAULT 0,
        energy_kwh DECIMAL(12,3) NOT NULL DEFAULT 0,
        timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        created_at DATE NOT NULL DEFAULT CURRENT_DATE
      )
    `);
    console.log('✅ Таблиця energy_data створена');
    
    // Денна енергія
    await client.query(`
      CREATE TABLE daily_energy (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255) NOT NULL,
        date DATE NOT NULL,
        total_energy_kwh DECIMAL(10,3) NOT NULL,
        max_power_kw DECIMAL(10,3),
        avg_power_kw DECIMAL(10,3),
        data_points INTEGER DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT daily_energy_unique UNIQUE (device_id, date)
      )
    `);
    console.log('✅ Таблиця daily_energy створена');
    
    // Режими енергії (ОНОВЛЕНО: додано heating_enabled)
    await client.query(`
      CREATE TABLE device_energy_modes (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255) UNIQUE NOT NULL,
        current_mode VARCHAR(50) NOT NULL DEFAULT 'solar',
        heating_enabled BOOLEAN NOT NULL DEFAULT true,
        last_changed TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        changed_by VARCHAR(50) DEFAULT 'manual',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT valid_energy_mode CHECK (current_mode IN ('solar', 'grid'))
      )
    `);
    console.log('✅ Таблиця device_energy_modes створена (з опаленням)');
    
    // Розклади - ТІЛЬКИ RANGE (спрощено)
    await client.query(`
      CREATE TABLE energy_schedules (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255) NOT NULL,
        user_id INTEGER REFERENCES users(id) ON DELETE CASCADE,
        name VARCHAR(255) NOT NULL,
        target_mode VARCHAR(50) NOT NULL,
        
        -- Діапазон часу
        start_hour INTEGER NOT NULL CHECK (start_hour >= 0 AND start_hour <= 23),
        start_minute INTEGER NOT NULL CHECK (start_minute >= 0 AND start_minute <= 59),
        end_hour INTEGER NOT NULL CHECK (end_hour >= 0 AND end_hour <= 23),
        end_minute INTEGER NOT NULL CHECK (end_minute >= 0 AND end_minute <= 59),
        
        -- Повторення
        repeat_type VARCHAR(50) NOT NULL DEFAULT 'daily',
        repeat_days INTEGER[] DEFAULT NULL,
        
        -- Метадані
        last_executed TIMESTAMP DEFAULT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        
        CONSTRAINT valid_target_mode CHECK (target_mode IN ('solar', 'grid')),
        CONSTRAINT valid_repeat_type CHECK (repeat_type IN ('daily', 'weekly', 'weekdays', 'weekends'))
      )
    `);
    console.log('✅ Таблиця energy_schedules створена (тільки RANGE)');
    
    // Історія перемикань
    await client.query(`
      CREATE TABLE energy_mode_history (
        id SERIAL PRIMARY KEY,
        device_id VARCHAR(255) NOT NULL,
        from_mode VARCHAR(50),
        to_mode VARCHAR(50) NOT NULL,
        changed_by VARCHAR(50) NOT NULL,
        schedule_id INTEGER REFERENCES energy_schedules(id) ON DELETE SET NULL,
        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT valid_from_mode CHECK (from_mode IN ('solar', 'grid', NULL)),
        CONSTRAINT valid_to_mode CHECK (to_mode IN ('solar', 'grid'))
      )
    `);
    console.log('✅ Таблиця energy_mode_history створена');
    
    // Створюємо індекси
    console.log('📇 Створюємо індекси...');
    
    await client.query('CREATE INDEX idx_users_google_id ON users(google_id)');
    await client.query('CREATE INDEX idx_users_email ON users(email)');
    await client.query('CREATE INDEX idx_devices_device_id ON devices(device_id)');
    await client.query('CREATE INDEX idx_device_history_device_id_timestamp ON device_history(device_id, timestamp DESC)');
    await client.query('CREATE INDEX idx_user_devices_user_id ON user_devices(user_id)');
    await client.query('CREATE INDEX idx_user_devices_device_id ON user_devices(device_id)');
    
    await client.query('CREATE INDEX idx_energy_data_device_id ON energy_data(device_id)');
    await client.query('CREATE INDEX idx_energy_data_timestamp ON energy_data(timestamp DESC)');
    await client.query('CREATE INDEX idx_energy_data_device_timestamp ON energy_data(device_id, timestamp DESC)');
    await client.query('CREATE INDEX idx_energy_data_created_at ON energy_data(created_at DESC)');
    await client.query('CREATE INDEX idx_daily_energy_device_id ON daily_energy(device_id)');
    await client.query('CREATE INDEX idx_daily_energy_date ON daily_energy(date DESC)');
    
    await client.query('CREATE INDEX idx_energy_modes_device_id ON device_energy_modes(device_id)');
    await client.query('CREATE INDEX idx_schedules_device_id ON energy_schedules(device_id)');
    await client.query('CREATE INDEX idx_schedules_user_id ON energy_schedules(user_id)');
    await client.query('CREATE INDEX idx_history_device_id ON energy_mode_history(device_id)');
    await client.query('CREATE INDEX idx_history_timestamp ON energy_mode_history(timestamp DESC)');
    
    console.log('✅ Індекси створено');
    
    // Тригер для автоматичного оновлення updated_at
    console.log('🔧 Створюємо тригери...');
    
    await client.query(`
      CREATE OR REPLACE FUNCTION update_updated_at_column()
      RETURNS TRIGGER AS $$
      BEGIN
        NEW.updated_at = CURRENT_TIMESTAMP;
        RETURN NEW;
      END;
      $$ LANGUAGE plpgsql;
    `);
    
    await client.query(`
      CREATE TRIGGER trigger_update_schedules_updated_at
      BEFORE UPDATE ON energy_schedules
      FOR EACH ROW
      EXECUTE FUNCTION update_updated_at_column();
    `);
    
    await client.query(`
      CREATE TRIGGER trigger_update_energy_modes_updated_at
      BEFORE UPDATE ON device_energy_modes
      FOR EACH ROW
      EXECUTE FUNCTION update_updated_at_column();
    `);
    
    console.log('✅ Тригери створено');
    
    console.log('\n✅ База даних успішно створена!');
    console.log('\n📋 Особливості системи:');
    console.log('   • Тільки RANGE розклади (діапазони часу)');
    console.log('   • Автоматичне визначення режиму поза діапазоном');
    console.log('   • Керування опаленням для кожного пристрою');
    console.log('   • Розклади завжди активні');
    console.log('   • Максимум 3 розклади на пристрій');
    console.log('\n💡 Наступні кроки:');
    console.log('   1. Запустіть сервер: npm start');
    console.log('   2. Перевірте підключення: curl http://localhost:8080/health');
    console.log('   3. Протестуйте авторизацію через Google OAuth');
    
  } catch (error) {
    console.error('❌ Помилка при створенні БД:', error.message);
    console.error('\n🔍 Деталі помилки:', error);
    process.exit(1);
  } finally {
    client.release();
    pool.end();
  }
}

console.log('🔄 Solar Controller - Database Reset Tool');
console.log('==========================================');
console.log('⚠️  WARNING: This will DELETE ALL DATA in the database!');
console.log('📊 Database:', process.env.DB_NAME);
console.log('🖥️  Host:', process.env.DB_HOST);
console.log('==========================================\n');

resetDatabase().catch(error => {
  console.error('Fatal error:', error);
  process.exit(1);
});