// server-ws.js
const WebSocket = require('ws')

const wss = new WebSocket.Server({ port: 8080 }, () => {
	console.log('WebSocket server listening on ws://localhost:8080')
})
// Store rooms: { roomName: [ws1, ws2], ... }
let rooms = {};
// Store client info: WeakMap to associate ws with room info
let clientInfo = new WeakMap();

wss.on('connection', (ws, req) => {
	console.log('Client connected')

	// send welcome
	ws.send(
		JSON.stringify({ type: 'system', payload: { message: 'Bienvenido al WS de prueba. Por favor únete a una sala.' } })
	)

	ws.on('message', (raw) => {
		console.log('Received message from client')
		let msg
		try {
			msg = JSON.parse(raw)
		} catch (e) {
			msg = { type: 'text', payload: raw.toString() }
		}

		// Handle GET ROOMS LIST
		if (msg.type === 'get-rooms') {
			const roomsList = Object.keys(rooms).map(roomName => ({
				name: roomName,
				participants: rooms[roomName].length,
				available: rooms[roomName].length < 2
			}));
			
			ws.send(JSON.stringify({
				type: 'rooms-list',
				payload: { rooms: roomsList }
			}));
			return;
		}

		// Handle JOIN ROOM
		if (msg.type === 'join') {
			const roomName = msg.payload.roomName;
			const userName = msg.payload.userName || 'Anónimo';

			// Initialize room if it doesn't exist
			if (!rooms[roomName]) {
				rooms[roomName] = [];
			}

			// Check if room is full (max 2 people)
			if (rooms[roomName].length >= 2) {
				ws.send(JSON.stringify({
					type: 'error',
					payload: { message: `La sala "${roomName}" está llena (máximo 2 personas)` }
				}));
				return;
			}

			// Add client to room
			rooms[roomName].push(ws);
			clientInfo.set(ws, { roomName, userName });

			// Notify client
			ws.send(JSON.stringify({
				type: 'joined',
				payload: { 
					message: `Te has unido a la sala "${roomName}"`,
					roomName: roomName,
					userName: userName,
					participants: rooms[roomName].length
				}
			}));

			// Notify other members in the room
			rooms[roomName].forEach(client => {
				if (client !== ws && client.readyState === WebSocket.OPEN) {
					client.send(JSON.stringify({
						type: 'user-joined',
						payload: {
							message: `${userName} se ha unido a la sala`,
							userName: userName,
							participants: rooms[roomName].length
						}
					}));
				}
			});

			console.log(`User ${userName} joined room ${roomName}. Total in room: ${rooms[roomName].length}`);
			
			// Notify all connected clients about room list update
			broadcastRoomsList();
			return;
		}

		// Handle regular messages - only send to room members
		const info = clientInfo.get(ws);
		if (!info || !info.roomName) {
			ws.send(JSON.stringify({
				type: 'error',
				payload: { message: 'Debes unirte a una sala primero' }
			}));
			return;
		}

		// Determine broadcast structure based on message type
		let broadcast;
		if (msg.type === 'file') {
			broadcast = JSON.stringify({
				type: 'broadcast',
				messageType: 'file',
				payload: {
					from: info.userName,
					roomName: info.roomName,
					fileName: msg.payload.fileName,
					fileSize: msg.payload.fileSize,
					fileType: msg.payload.fileType,
					fileData: msg.payload.fileData,
					receivedAt: Date.now(),
				},
			});
		} else {
			// Handle text messages properly
			let messageText = '';
			if (typeof msg.payload === 'string') {
				messageText = msg.payload;
			} else if (msg.payload && msg.payload.text) {
				messageText = msg.payload.text;
			} else if (msg.payload && msg.payload.message) {
				messageText = msg.payload.message;
			} else {
				messageText = String(msg.payload);
			}

			broadcast = JSON.stringify({
				type: 'broadcast',
				messageType: 'text',
				payload: {
					from: info.userName,
					roomName: info.roomName,
					message: messageText,
					text: messageText,
					receivedAt: Date.now(),
				},
			});
		}

		// Send only to room members
		const roomClients = rooms[info.roomName] || [];
		roomClients.forEach((client) => {
			if (client.readyState === WebSocket.OPEN) {
				client.send(broadcast);
			}
		});
	})

	ws.on('close', () => {
		console.log('Client disconnected')
		
		// Remove client from room
		const info = clientInfo.get(ws);
		if (info && info.roomName) {
			const room = rooms[info.roomName];
			if (room) {
				const index = room.indexOf(ws);
				if (index > -1) {
					room.splice(index, 1);
				}

				// Notify remaining members
				room.forEach(client => {
					if (client.readyState === WebSocket.OPEN) {
						client.send(JSON.stringify({
							type: 'user-left',
							payload: {
								message: `${info.userName} ha salido de la sala`,
								userName: info.userName,
								participants: room.length
							}
						}));
					}
				});

				// Clean up empty rooms
				if (room.length === 0) {
					delete rooms[info.roomName];
					console.log(`Room ${info.roomName} deleted (empty)`);
				}
				
				// Notify all connected clients about room list update
				broadcastRoomsList();
			}
			clientInfo.delete(ws);
		}
	})

	ws.on('error', (err) => {
		console.error('WS Error:', err)
	})
})

// Broadcast rooms list to all connected clients
function broadcastRoomsList() {
	const roomsList = Object.keys(rooms).map(roomName => ({
		name: roomName,
		participants: rooms[roomName].length,
		available: rooms[roomName].length < 2
	}));
	
	const message = JSON.stringify({
		type: 'rooms-list',
		payload: { rooms: roomsList }
	});
	
	wss.clients.forEach((client) => {
		if (client.readyState === WebSocket.OPEN) {
			// Only send to clients not in a room yet
			const info = clientInfo.get(client);
			if (!info || !info.roomName) {
				client.send(message);
			}
		}
	});
}
