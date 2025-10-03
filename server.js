const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const sqlite3 = require('sqlite3').verbose();
const mqtt = require('mqtt');

const app = express();
const server = http.createServer(app);
const io = new Server(server);
const db = new sqlite3.Database('iot.db', (err) => {
  if (err) console.error('Database opening error:', err);
  else console.log('Database connected to iot.db');
});

db.serialize(() => {
  db.run('CREATE TABLE IF NOT EXISTS sensors (id INTEGER PRIMARY KEY AUTOINCREMENT, temp REAL, hum REAL, light REAL, ts TEXT)', (err) => {
    if (err) console.error('Create sensors table error:', err);
  });
  db.run('CREATE TABLE IF NOT EXISTS history (id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT, action TEXT, ts TEXT)', (err) => {
    if (err) console.error('Create history table error:', err);
  });
});

app.use(express.static('public'));

// API /api/sensors
app.get('/api/sensors', (req, res) => {
  const page = parseInt(req.query.page) || 1;
  const limit = parseInt(req.query.limit) || 50;
  const offset = (page - 1) * limit;
  const search = req.query.search ? `%${req.query.search}%` : null;
  const sort_key = req.query.sort_key || 'ts';
  const sort_dir = req.query.sort_dir && req.query.sort_dir.toUpperCase() === 'ASC' ? 'ASC' : 'DESC';
  const allowed_sort_keys = ['id', 'temp', 'hum', 'light', 'ts'];
  const safe_sort_key = allowed_sort_keys.includes(sort_key) ? sort_key : 'ts';

  console.log('API /api/sensors called with:', { page, limit, search, sort_key, sort_dir });

  let whereClause = '';
  let params = [];
  if (search) {
    whereClause = 'WHERE CAST(id AS TEXT) LIKE ? OR CAST(temp AS TEXT) LIKE ? OR CAST(hum AS TEXT) LIKE ? OR CAST(light AS TEXT) LIKE ? OR ts LIKE ?';
    params = [search, search, search, search, search];
  }

  db.get(`SELECT COUNT(*) as count FROM sensors ${whereClause}`, params, (err, countResult) => {
    if (err) {
      console.error('Sensors count query error:', err);
      return res.status(500).json({ error: err.message });
    }
    const total = countResult.count || 0;
    const totalPages = Math.ceil(total / limit);

    const selectParams = [...params, limit, offset];
    db.all(
      `SELECT * FROM sensors ${whereClause} ORDER BY ${safe_sort_key} ${sort_dir} LIMIT ? OFFSET ?`,
      selectParams,
      (err, rows) => {
        if (err) {
          console.error('Sensors select query error:', err);
          return res.status(500).json({ error: err.message });
        }
        console.log('API /api/sensors returning:', { rowCount: rows.length });
        res.json({
          rows: rows || [],
          currentPage: page,
          totalPages,
          totalRecords: total
        });
      }
    );
  });
});

// API /api/history
app.get('/api/history', (req, res) => {
  const page = parseInt(req.query.page) || 1;
  const limit = parseInt(req.query.limit) || 50;
  const offset = (page - 1) * limit;
  const search = req.query.search ? `%${req.query.search}%` : null;
  const sort_key = req.query.sort_key || 'ts';
  const sort_dir = req.query.sort_dir && req.query.sort_dir.toUpperCase() === 'ASC' ? 'ASC' : 'DESC';
  const allowed_sort_keys = ['id', 'device', 'action', 'ts'];
  const safe_sort_key = allowed_sort_keys.includes(sort_key) ? sort_key : 'ts';

  console.log('API /api/history called with:', { page, limit, search, sort_key, sort_dir });

  let whereClause = '';
  let params = [];
  if (search) {
    whereClause = 'WHERE CAST(id AS TEXT) LIKE ? OR device LIKE ? OR action LIKE ? OR ts LIKE ?';
    params = [search, search, search, search];
  }

  db.get(`SELECT COUNT(*) as count FROM history ${whereClause}`, params, (err, countResult) => {
    if (err) {
      console.error('History count query error:', err);
      return res.status(500).json({ error: err.message });
    }
    const total = countResult.count || 0;
    const totalPages = Math.ceil(total / limit);

    const selectParams = [...params, limit, offset];
    db.all(
      `SELECT * FROM history ${whereClause} ORDER BY ${safe_sort_key} ${sort_dir} LIMIT ? OFFSET ?`,
      selectParams,
      (err, rows) => {
        if (err) {
          console.error('History select query error:', err);
          return res.status(500).json({ error: err.message });
        }
        console.log('API /api/history returning:', { rowCount: rows.length });
        res.json({
          rows: rows || [],
          currentPage: page,
          totalPages,
          totalRecords: total
        });
      }
    );
  });
});

// API /api/device-states
app.get('/api/device-states', (req, res) => {
  console.log('API /api/device-states called');
  db.all('SELECT device, action FROM history WHERE device IN ("fan", "light", "ac") ORDER BY ts DESC', [], (err, rows) => {
    if (err) {
      console.error('Device states query error:', err);
      return res.status(500).json({ error: err.message });
    }
    const states = { fan: false, light: false, ac: false };
    rows.forEach(row => {
      if (!states[row.device]) return;
      states[row.device] = row.action === 'ON';
    });
    console.log('API /api/device-states returning:', states);
    res.json(states);
  });
});

// MQTT
const mqttClient = mqtt.connect('mqtt://localhost:1883', {
  username: 'thang',
  password: '123'
});
mqttClient.on('connect', () => {
  console.log('Connected to MQTT broker');
  mqttClient.subscribe('iot/sensor', (err) => {
    if (err) console.error('MQTT subscribe error:', err);
    else console.log('Subscribed to iot/sensor');
  });
});
mqttClient.on('error', (err) => {
  console.error('MQTT client error:', err);
});
mqttClient.on('message', (topic, message) => {
  if (topic === 'iot/sensor') {
    try {
      const data = JSON.parse(message.toString());
      console.log('Received MQTT message:', data);
      const { temp, hum, light, ts = new Date().toISOString() } = data;
      db.run('INSERT INTO sensors (temp, hum, light, ts) VALUES (?, ?, ?, ?)', [temp, hum, light, ts], (err) => {
        if (err) {
          console.error('Insert sensor error:', err);
        } else {
          console.log(`Inserted to sensors: temp=${temp}, hum=${hum}, light=${light}, ts=${ts}`);
          io.emit('sensor:update', { temp, hum, light, ts });
          console.log('Emitted sensor:update');
        }
      });
    } catch (error) {
      console.error('MQTT message parse error:', error);
    }
  }
});

// Socket.IO
io.on('connection', (socket) => {
  console.log('Client connected to Socket.IO, socket ID:', socket.id);
  socket.on('device:control', ({ device, action }) => {
    if (!device || !action || !['fan', 'light', 'ac'].includes(device) || !['ON', 'OFF'].includes(action)) {
      console.error('Invalid device:control data:', { device, action });
      socket.emit('error', { message: 'Invalid device or action', data: { device, action } });
      return;
    }
    const timestamp = new Date().toISOString();
    console.log(`Received device:control: ${device} ${action} at ${timestamp}`);
    // Publish to MQTT
    const mqttMessage = JSON.stringify({ device, action });
    mqttClient.publish('iot/control', mqttMessage, (err) => {
      if (err) {
        console.error('MQTT publish error:', err, 'Message:', mqttMessage);
        socket.emit('error', { message: 'Failed to publish to MQTT', error: err.message });
      } else {
        console.log(`Published to MQTT iot/control: ${mqttMessage}`);
      }
    });
    // Insert into history
    db.run('INSERT INTO history (device, action, ts) VALUES (?, ?, ?)', [device, action, timestamp], function(err) {
      if (err) {
        console.error('Insert history error:', err);
        socket.emit('error', { message: 'Failed to insert history', error: err.message });
      } else {
        const historyId = this.lastID;
        console.log(`Inserted to history: id=${historyId}, device=${device}, action=${action}, ts=${timestamp}`);
        io.emit('device:control', { id: historyId, device, action, ts: timestamp });
        console.log(`Emitted device:control: id=${historyId}, device=${device}, action=${action}`);
      }
    });
  });
  socket.on('disconnect', () => {
    console.log('Client disconnected, socket ID:', socket.id);
  });
});

server.listen(3000, () => {
  console.log('Server listening on port 3000');
});