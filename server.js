const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const io = socketIo(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

app.use(cors());
app.use(express.static('public'));

// Stockage des appels en cours
const activeCalls = new Map();
// Stockage des streams audio par socket
const audioStreams = new Map();

io.on('connection', (socket) => {
  console.log('Nouveau client connecté:', socket.id);

  socket.on('join-call', ({ codec, user }) => {
    console.log(`Tentative de rejoindre le codec: ${codec} par ${user}`);
    
    if (!activeCalls.has(codec)) {
      // Créer un nouvel appel
      activeCalls.set(codec, {
        users: [{
          id: socket.id,
          name: user || `User-${socket.id.substring(0, 5)}`,
          audioMuted: false,
          videoMuted: false
        }],
        messages: []
      });
      
      socket.join(codec);
      socket.emit('call-joined', { 
        status: 'waiting', 
        users: activeCalls.get(codec).users 
      });
      
      console.log(`Appel créé pour le codec: ${codec}`);
    } else {
      const call = activeCalls.get(codec);
      
      if (call.users.length >= 2) {
        // Appel plein
        socket.emit('call-full');
        return;
      }
      
      // Rejoindre l'appel existant
      call.users.push({
        id: socket.id,
        name: user || `User-${socket.id.substring(0, 5)}`,
        audioMuted: false,
        videoMuted: false
      });
      
      socket.join(codec);
      
      // Notifier tous les utilisateurs de l'appel
      io.to(codec).emit('user-joined', {
        user: call.users[call.users.length - 1],
        allUsers: call.users
      });
      
      // Mettre à jour le statut du premier utilisateur
      io.to(call.users[0].id).emit('call-started', { 
        users: call.users 
      });
      
      console.log(`Utilisateur a rejoint le codec: ${codec}`);
    }
  });

  // Nouveau : Recevoir les données audio
  socket.on('audio-data', ({ codec, audioData }) => {
    // Transmettre les données audio à tous les autres utilisateurs du même codec
    socket.to(codec).emit('audio-stream', {
      from: socket.id,
      audioData: audioData
    });
  });

  socket.on('send-message', ({ codec, message, sender }) => {
    const call = activeCalls.get(codec);
    if (call) {
      const msg = {
        id: Date.now(),
        text: message,
        sender: sender || `User-${socket.id.substring(0, 5)}`,
        timestamp: new Date().toLocaleTimeString('fr-FR', { 
          hour: '2-digit', 
          minute: '2-digit' 
        })
      };
      
      call.messages.push(msg);
      io.to(codec).emit('new-message', msg);
    }
  });

  socket.on('toggle-audio', ({ codec, muted }) => {
    const call = activeCalls.get(codec);
    if (call) {
      const user = call.users.find(u => u.id === socket.id);
      if (user) {
        user.audioMuted = muted;
        socket.to(codec).emit('user-updated', { userId: socket.id, audioMuted: muted });
      }
    }
  });

  socket.on('leave-call', ({ codec }) => {
    const call = activeCalls.get(codec);
    if (call) {
      // Retirer l'utilisateur
      const userIndex = call.users.findIndex(u => u.id === socket.id);
      if (userIndex !== -1) {
        call.users.splice(userIndex, 1);
        
        // Si l'appel est vide, le supprimer
        if (call.users.length === 0) {
          activeCalls.delete(codec);
        } else {
          // Notifier les autres utilisateurs
          io.to(codec).emit('user-left', { userId: socket.id });
        }
      }
      
      socket.leave(codec);
    }
  });

  socket.on('disconnect', () => {
    console.log('Client déconnecté:', socket.id);
    
    // Retirer l'utilisateur de tous les appels
    for (const [codec, call] of activeCalls.entries()) {
      const userIndex = call.users.findIndex(u => u.id === socket.id);
      if (userIndex !== -1) {
        call.users.splice(userIndex, 1);
        
        if (call.users.length === 0) {
          activeCalls.delete(codec);
        } else {
          io.to(codec).emit('user-left', { userId: socket.id });
        }
        break;
      }
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Serveur démarré sur le port ${PORT}`);
});