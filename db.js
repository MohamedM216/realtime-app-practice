const { Pool } = require('pg')

const pool = new Pool({
    connectionString: 'postgres://postgres:2162004@localhost:5432/socketio_dg',
    max: 20,
    idleTimeoutMillis: 300000,
    connectionTimeoutMillis: 300000,
})

pool.on('error', (err) => {
  console.error('Unexpected databasae error:', err);
});

module.exports = { 
    pool,
    query: (text, params) => pool.query(text, params),
}