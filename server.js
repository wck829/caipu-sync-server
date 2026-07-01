const WebSocket = require('ws');

const PORT = process.env.PORT || 9120;

const server = new WebSocket.Server({ port: PORT, host: '0.0.0.0' });

const rooms = {};

console.log('=== 小潘潘菜谱同步服务器 ===');
console.log('WebSocket server running on port ' + PORT);
console.log('等待小程序连接...\n');

function genRoomId() {
  var chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  var id = '';
  for (var i = 0; i < 5; i++) {
    id += chars[Math.floor(Math.random() * chars.length)];
  }
  return id;
}

function getRoomInfo(roomId) {
  return {
    roomId: roomId,
    memberCount: rooms[roomId] ? rooms[roomId].clients.size : 0,
    dishes: rooms[roomId] ? Array.from(rooms[roomId].dishes.values()) : [],
    cart: rooms[roomId] ? Array.from(rooms[roomId].cart.values()) : [],
    ordered: rooms[roomId] ? rooms[roomId].ordered : [],
    history: rooms[roomId] ? rooms[roomId].history : []
  };
}

function broadcast(roomId, msg, excludeClient) {
  if (!rooms[roomId]) return;
  var data = JSON.stringify(msg);
  rooms[roomId].clients.forEach(function(client) {
    if (client !== excludeClient && client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  });
}

function broadcastRoomInfo(roomId) {
  if (!rooms[roomId]) return;
  var msg = {
    type: 'sync',
    roomInfo: getRoomInfo(roomId),
    timestamp: Date.now()
  };
  broadcast(roomId, msg);
}

function broadcastMemberUpdate(roomId) {
  if (!rooms[roomId]) return;
  var count = rooms[roomId].clients.size;
  var msg = {
    type: 'memberUpdate',
    memberCount: count,
    timestamp: Date.now()
  };
  broadcast(roomId, msg);
}

server.on('connection', function connection(ws, req) {
  var clientRoomId = null;
  var clientName = '匿名用户';

  console.log('新连接: ' + req.socket.remoteAddress);

  ws.on('message', function message(raw) {
    var msg;
    try {
      msg = JSON.parse(raw);
    } catch (e) {
      return;
    }

    console.log('收到消息:', msg.type, msg.roomId || '');

    switch (msg.type) {

      case 'createRoom':
        var newRoomId = genRoomId();
        while (rooms[newRoomId]) {
          newRoomId = genRoomId();
        }
        rooms[newRoomId] = {
          clients: new Set(),
          dishes: new Map(),
          cart: new Map(),
          ordered: [],
          history: [],
          createdAt: Date.now()
        };
        rooms[newRoomId].clients.add(ws);
        clientRoomId = newRoomId;
        if (msg.userName) clientName = msg.userName;

        ws.send(JSON.stringify({
          type: 'roomCreated',
          roomId: newRoomId,
          roomInfo: getRoomInfo(newRoomId),
          timestamp: Date.now()
        }));

        console.log('  -> 创建房间: ' + newRoomId + ' (用户: ' + clientName + ')');
        break;

      case 'joinRoom':
        var roomId = msg.roomId;
        if (!rooms[roomId]) {
          ws.send(JSON.stringify({
            type: 'error',
            message: '房间不存在',
            timestamp: Date.now()
          }));
          return;
        }
        rooms[roomId].clients.add(ws);
        clientRoomId = roomId;
        if (msg.userName) clientName = msg.userName;

        ws.send(JSON.stringify({
          type: 'joined',
          roomId: roomId,
          roomInfo: getRoomInfo(roomId),
          memberCount: rooms[roomId].clients.size,
          timestamp: Date.now()
        }));

        broadcastMemberUpdate(roomId);

        console.log('  -> 加入房间: ' + roomId + ' (用户: ' + clientName + ', 在线: ' + rooms[roomId].clients.size + ')');
        break;

      case 'syncDishes':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        if (msg.dishes) {
          rooms[clientRoomId].dishes = new Map();
          msg.dishes.forEach(function(d) {
            rooms[clientRoomId].dishes.set(d.id, d);
          });
        }
        broadcast(clientRoomId, {
          type: 'syncDishes',
          dishes: Array.from(rooms[clientRoomId].dishes.values()),
          fromUser: clientName,
          timestamp: Date.now()
        }, ws);

        console.log('  -> 同步菜品: ' + rooms[clientRoomId].dishes.size + ' 道');
        break;

      case 'addDish':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        if (msg.dish) {
          rooms[clientRoomId].dishes.set(msg.dish.id, msg.dish);
        }
        broadcast(clientRoomId, {
          type: 'dishAdded',
          dish: msg.dish,
          fromUser: clientName,
          timestamp: Date.now()
        }, ws);

        console.log('  -> 新增菜品: ' + (msg.dish ? msg.dish.name : ''));
        break;

      case 'deleteDish':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        if (msg.dishId !== undefined) {
          rooms[clientRoomId].dishes.delete(msg.dishId);
        }
        broadcast(clientRoomId, {
          type: 'dishDeleted',
          dishId: msg.dishId,
          fromUser: clientName,
          timestamp: Date.now()
        }, ws);

        console.log('  -> 删除菜品: ' + msg.dishId);
        break;

      case 'updateDish':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        if (msg.dish && msg.dish.id !== undefined) {
          rooms[clientRoomId].dishes.set(msg.dish.id, msg.dish);
        }
        broadcast(clientRoomId, {
          type: 'dishUpdated',
          dish: msg.dish,
          fromUser: clientName,
          timestamp: Date.now()
        }, ws);

        console.log('  -> 修改菜品: ' + (msg.dish ? msg.dish.name : ''));
        break;

      case 'addToCart':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        if (msg.item) {
          var existing = rooms[clientRoomId].cart.get(msg.item.dishId);
          if (existing) {
            existing.qty += msg.item.qty || 1;
          } else {
            rooms[clientRoomId].cart.set(msg.item.dishId, msg.item);
          }
        }
        broadcast(clientRoomId, {
          type: 'cartUpdated',
          cart: Array.from(rooms[clientRoomId].cart.values()),
          fromUser: clientName,
          timestamp: Date.now()
        }, ws);

        console.log('  -> 购物车更新 (来自: ' + clientName + ')');
        break;

      case 'minusFromCart':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        if (msg.dishId !== undefined) {
          var item = rooms[clientRoomId].cart.get(msg.dishId);
          if (item) {
            item.qty -= 1;
            if (item.qty <= 0) {
              rooms[clientRoomId].cart.delete(msg.dishId);
            }
          }
        }
        broadcast(clientRoomId, {
          type: 'cartUpdated',
          cart: Array.from(rooms[clientRoomId].cart.values()),
          fromUser: clientName,
          timestamp: Date.now()
        }, ws);
        break;

      case 'clearCart':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        rooms[clientRoomId].cart.clear();
        broadcast(clientRoomId, {
          type: 'cartUpdated',
          cart: [],
          fromUser: clientName,
          timestamp: Date.now()
        });
        break;

      case 'placeOrder':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        var cartItems = Array.from(rooms[clientRoomId].cart.values());
        cartItems.forEach(function(item) {
          var existing = rooms[clientRoomId].ordered.find(function(o) {
            return o.dishId === item.dishId && !o.done;
          });
          if (existing) {
            existing.qty += item.qty;
          } else {
            var ordered = JSON.parse(JSON.stringify(item));
            ordered.done = false;
            ordered.orderedTime = Date.now();
            ordered.orderedBy = clientName;
            rooms[clientRoomId].ordered.push(ordered);
          }
        });
        rooms[clientRoomId].cart.clear();
        broadcast(clientRoomId, {
          type: 'orderPlaced',
          ordered: rooms[clientRoomId].ordered,
          cart: [],
          fromUser: clientName,
          timestamp: Date.now()
        });

        console.log('  -> 下单: ' + cartItems.length + ' 项 (来自: ' + clientName + ')');
        break;

      case 'toggleDone':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        var orderedItem = rooms[clientRoomId].ordered.find(function(o) {
          return o.dishId === msg.dishId;
        });
        if (orderedItem) {
          orderedItem.done = !orderedItem.done;
        }
        broadcast(clientRoomId, {
          type: 'orderedUpdated',
          ordered: rooms[clientRoomId].ordered,
          fromUser: clientName,
          timestamp: Date.now()
        });
        break;

      case 'markAllDone':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        rooms[clientRoomId].ordered.forEach(function(o) {
          o.done = true;
        });
        broadcast(clientRoomId, {
          type: 'orderedUpdated',
          ordered: rooms[clientRoomId].ordered,
          fromUser: clientName,
          timestamp: Date.now()
        });
        break;

      case 'checkout':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        var checkedItems = rooms[clientRoomId].ordered.filter(function(o) {
          return o.done;
        });
        if (checkedItems.length === 0) return;
        var totalQty = 0;
        var totalAmount = 0;
        checkedItems.forEach(function(i) {
          totalQty += i.qty;
          totalAmount += i.qty * i.price;
        });
        var packingFee = totalQty * 1;
        var total = totalAmount + packingFee;
        var order = {
          id: Date.now(),
          orderTime: Date.now(),
          items: checkedItems,
          totalQty: totalQty,
          totalAmount: totalAmount,
          packingFee: packingFee,
          total: total,
          checkoutBy: clientName
        };
        rooms[clientRoomId].history.unshift(order);
        if (rooms[clientRoomId].history.length > 50) {
          rooms[clientRoomId].history = rooms[clientRoomId].history.slice(0, 50);
        }
        rooms[clientRoomId].ordered = rooms[clientRoomId].ordered.filter(function(o) {
          return !o.done;
        });
        broadcast(clientRoomId, {
          type: 'checkoutDone',
          ordered: rooms[clientRoomId].ordered,
          history: rooms[clientRoomId].history,
          fromUser: clientName,
          timestamp: Date.now()
        });

        console.log('  -> 结算: ¥' + total + ' (来自: ' + clientName + ')');
        break;

      case 'clearHistory':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        rooms[clientRoomId].history = [];
        broadcast(clientRoomId, {
          type: 'historyCleared',
          history: [],
          fromUser: clientName,
          timestamp: Date.now()
        });
        break;

      case 'requestSync':
        if (!clientRoomId || !rooms[clientRoomId]) return;
        ws.send(JSON.stringify({
          type: 'sync',
          roomInfo: getRoomInfo(clientRoomId),
          timestamp: Date.now()
        }));
        break;

      case 'leaveRoom':
        if (clientRoomId && rooms[clientRoomId]) {
          rooms[clientRoomId].clients.delete(ws);
          broadcastMemberUpdate(clientRoomId);
          if (rooms[clientRoomId].clients.size === 0) {
            delete rooms[clientRoomId];
            console.log('  -> 房间 ' + clientRoomId + ' 已空，自动销毁');
          }
          clientRoomId = null;
        }
        break;

      default:
        console.log('  -> 未知消息类型:', msg.type);
    }
  });

  ws.on('close', function() {
    console.log('连接断开: ' + clientName);
    if (clientRoomId && rooms[clientRoomId]) {
      rooms[clientRoomId].clients.delete(ws);
      broadcastMemberUpdate(clientRoomId);
      if (rooms[clientRoomId].clients.size === 0) {
        delete rooms[clientRoomId];
        console.log('  -> 房间 ' + clientRoomId + ' 已空，自动销毁');
      }
    }
  });

  ws.on('error', function(err) {
    console.error('WebSocket错误:', err.message);
  });
});

setInterval(function() {
  var roomCount = Object.keys(rooms).length;
  var totalClients = 0;
  for (var id in rooms) {
    totalClients += rooms[id].clients.size;
  }
  console.log('[' + new Date().toLocaleTimeString() + '] 活跃房间: ' + roomCount + ' | 在线用户: ' + totalClients);
}, 30000);
