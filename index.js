const express = require('express')
const http = require('http')
const bodyParser = require('body-parser')
const { pool, query } = require('./db')
const { Server } = require('socket.io')
const path = require('path')
const { availableParallelism } = require('os')
const { setupPrimary, createAdapter } = require('@socket.io/cluster-adapter')
const cluster = require('cluster')

const port = 3000

if (cluster.isPrimary) {
    const cores = availableParallelism()
    for (let i = 0; i < cores; ++i)
        cluster.fork({
            PORT: port + i    
        })

    return setupPrimary()
}

const app = express()
const httpServer = http.createServer(app)
const io = new Server(httpServer, {
    connectionStateRecovery: {}
})

io.adapter(createAdapter())

app.use(bodyParser.json())
app.use(bodyParser.urlencoded({ extended: true, }))

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'))
})

app.get('/health', (req, res) => {
    res.send('server is up :)')
})

io.on('connection', async (socket) => {
    console.log('a user connected')

    socket.on('chat message', async (msg) => {
        let result;
        try {
            result = await query('insert into message (content, client_offset) values ($1, $2) returning *', [msg, Date.now().toString()])
        } catch (err) {
            console.log('database error: ' + err.message)
            throw err;
        }
        let saved = result.rows[0]
        io.emit('chat message', { id: saved.id, msg: saved.content }) // msg, id, dummy client_offset
        // another approach for broadcasting
        // for (const [id, s] of io.of('/').sockets)
        //     s.emit('chat message', msg)
        console.log('message: ' + msg)
    })

    if (!socket.recovered) {
        try {
            let result = await query('select id, content from message where id > $1', 
                                        [Number(socket.handshake.auth.serverOffset) || 0])
            
            let saved = result.rows
            for (const row of saved) {
                console.log(`${row}`)                                    
                socket.emit('chat message', { id: row.id, msg: row.content })   // content, id
            }
        } catch (err) {
            console.log('database error: ' + err.message)
            throw err;
        }
    }

    // socket.on("connect", () => {
    //     console.log(socket.recovered ? "✅ Recovered session" : "🆕 New session");
    // });

    socket.onAny((eventName, ...args) => {
        console.log(`event name: ${eventName} -- args: ${args}`)
    })

    socket.on('disconnect', () => {
        console.log('user disconnected')
    })
})

app.get('/db', async (req, res) => {
    try {
        const testData = await pool.query('select now()')
        console.log('database connected successfully')
        res.status(200).send(`Database connected successfully. server time is ${testData.rows[0].now}`);
    } catch (err) {
        console.log('db error: ' + err.message)
        res.status(500).json({ message: 'Database connection error' })
    }
})

httpServer.listen(port, (err) => {
    if (err) {
        console.log('error: ' + err.message)
        throw err
    }
    console.log(`server runnig on port ${port}`)
})
