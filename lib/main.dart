import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:flutter/material.dart';
import 'package:web_socket_channel/web_socket_channel.dart';
import 'package:web_socket_channel/status.dart' as status;

void main() {
  runApp(const MyApp());
}

/// MyApp wrapper for compatibility with tests.
class MyApp extends StatelessWidget {
  const MyApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      debugShowCheckedModeBanner: false,
      title: 'Chat Local — Modern',
      theme: ThemeData.dark().copyWith(
        scaffoldBackgroundColor: const Color(0xFF0F1115),
        appBarTheme: const AppBarTheme(backgroundColor: Color(0xFF0B0D10)),
      ),
      home: const ChatPage(),
    );
  }
}

// Models
class ChatMessage {
  final String id;
  final String sender;
  final String text;
  final DateTime timestamp;

  ChatMessage({required this.id, required this.sender, required this.text, required this.timestamp});

  Map<String, dynamic> toJson() => {'id': id, 'sender': sender, 'text': text, 'timestamp': timestamp.toIso8601String()};

  factory ChatMessage.fromJson(Map<String, dynamic> json) => ChatMessage(
        id: json['id'] ?? UniqueKey().toString(),
        sender: json['sender'] ?? 'Unknown',
        text: json['text'] ?? '',
        timestamp: DateTime.tryParse(json['timestamp'] ?? '') ?? DateTime.now(),
      );
}

class RemoteUser {
  final String id;
  final String name;
  RemoteUser({required this.id, required this.name});
  factory RemoteUser.fromJson(Map<String, dynamic> json) => RemoteUser(id: json['id'] ?? json['name'] ?? UniqueKey().toString(), name: json['name'] ?? 'User');
}

enum ConnectionStatus { connecting, connected, disconnected }

// ChatService: separation of concerns
class ChatService {
  final String serverUrl;
  final String myName;

  late final WebSocketChannel _channel;

  final StreamController<ChatMessage> _messagesController = StreamController.broadcast();
  final StreamController<List<RemoteUser>> _usersController = StreamController.broadcast();
  final StreamController<Set<String>> _typingController = StreamController.broadcast();
  final StreamController<ConnectionStatus> _connectionController = StreamController.broadcast();
  final StreamController<String> _errorsController = StreamController.broadcast();

  Stream<ChatMessage> get messages => _messagesController.stream;
  Stream<List<RemoteUser>> get users => _usersController.stream;
  Stream<Set<String>> get typingUsers => _typingController.stream;
  Stream<ConnectionStatus> get connectionStatus => _connectionController.stream;
  Stream<String> get errors => _errorsController.stream;

  final List<RemoteUser> _users = [];
  final Set<String> _typingUsers = {};

  ChatService({required this.serverUrl, required this.myName});

  void connect() {
    _connectionController.add(ConnectionStatus.connecting);
    try {
      _channel = WebSocketChannel.connect(Uri.parse(serverUrl));
      _send({'type': 'join', 'name': myName});
      _connectionController.add(ConnectionStatus.connected);

      _channel.stream.listen((event) => _handle(event), onError: (e) {
        _errorsController.add('WebSocket error: $e');
        _connectionController.add(ConnectionStatus.disconnected);
      }, onDone: () {
        _connectionController.add(ConnectionStatus.disconnected);
      });
    } catch (e) {
      _errorsController.add('No se pudo conectar: $e');
      _connectionController.add(ConnectionStatus.disconnected);
    }
  }

  void _send(Map<String, dynamic> data) {
    try {
      _channel.sink.add(jsonEncode(data));
    } catch (e) {
      _errorsController.add('Error al enviar: $e');
    }
  }

  void sendMessage(String text) {
    final msg = ChatMessage(id: UniqueKey().toString(), sender: myName, text: text, timestamp: DateTime.now());
    // Send the message to the server and wait for the server to broadcast
    // it back to clients. Do NOT add the message locally here — doing so
    // causes the sender to see the message instantly. For a true messaging
    // experience, rely on the server echo so messages appear only when
    // delivered/broadcast.
    _send({'type': 'message', 'payload': msg.toJson()});
  }

  Timer? _typingTimer;
  void sendTyping(bool typing) {
    _send({'type': 'typing', 'name': myName, 'typing': typing});
    if (typing) {
      _typingTimer?.cancel();
      _typingTimer = Timer(const Duration(seconds: 2), () => _send({'type': 'typing', 'name': myName, 'typing': false}));
    }
  }

  void _handle(dynamic event) {
    try {
      final data = jsonDecode(event.toString()) as Map<String, dynamic>;
      final type = data['type'] as String? ?? '';

      if (type == 'message' && data['payload'] is Map) {
        _messagesController.add(ChatMessage.fromJson(Map<String, dynamic>.from(data['payload'])));
      } else if (type == 'users' && data['payload'] is List) {
        final list = (data['payload'] as List).map((e) => RemoteUser.fromJson(Map<String, dynamic>.from(e))).toList();
        _users
          ..clear()
          ..addAll(list);
        _usersController.add(List.unmodifiable(_users));
      } else if (type == 'user_join' && data['payload'] is Map) {
        final u = RemoteUser.fromJson(Map<String, dynamic>.from(data['payload']));
        _users.removeWhere((x) => x.id == u.id);
        _users.add(u);
        _usersController.add(List.unmodifiable(_users));
      } else if (type == 'user_leave') {
        final id = data['payload']?['id'] ?? data['id'];
        _users.removeWhere((u) => u.id == id);
        _usersController.add(List.unmodifiable(_users));
      } else if (type == 'typing') {
          final name = (data['name'] as String?) ?? (data['payload']?['name'] as String?) ?? '';
        final isTyping = (data['typing'] as bool?) ?? (data['payload']?['typing'] as bool?) ?? false;
          // Ignore typing events originating from ourselves — typing indicators
          // should show only when remote users are typing.
          if (name == myName) return;
          if (isTyping) _typingUsers.add(name); else _typingUsers.remove(name);
          _typingController.add(Set.unmodifiable(_typingUsers));
      }
    } catch (e) {
      _errorsController.add('Error procesando evento: $e');
    }
  }

  void disconnect() {
    try {
      _channel.sink.close(status.normalClosure);
    } catch (_) {}
    _connectionController.add(ConnectionStatus.disconnected);
  }

  void dispose() {
    _messagesController.close();
    _usersController.close();
    _typingController.close();
    _connectionController.close();
    _errorsController.close();
    _typingTimer?.cancel();
  }
}

// UI
class ChatPage extends StatefulWidget {
  const ChatPage({super.key});

  @override
  State<ChatPage> createState() => _ChatPageState();
}

class _ChatPageState extends State<ChatPage> with SingleTickerProviderStateMixin {
  late final String _myName;
  late final ChatService _service;

  final TextEditingController _textController = TextEditingController();
  final ScrollController _scrollController = ScrollController();

  final List<ChatMessage> _messages = [];
  List<RemoteUser> _users = [];
  Set<String> _typing = {};
  ConnectionStatus _status = ConnectionStatus.connecting;

  late final AnimationController _rgbController;

  @override
  void initState() {
    super.initState();
    final rnd = Random();
    const colors = ['Rojo', 'Azul', 'Verde', 'Amarillo', 'Morado', 'Naranja'];
    const animals = ['Lobo', 'Tigre', 'Águila', 'Delfín', 'León', 'Zorro'];
    _myName = '${colors[rnd.nextInt(colors.length)]} ${animals[rnd.nextInt(animals.length)]}';

    // Update serverUrl if your Node server uses another host/port
    _service = ChatService(serverUrl: 'ws://192.168.18.25:3000', myName: _myName);

    // Subscribe to all streams BEFORE calling connect() so we don't miss
    // the initial `connecting` / `connected` events emitted synchronously.
    _service.messages.listen((m) {
      setState(() => _messages.add(m));
      Future.delayed(const Duration(milliseconds: 50), () {
        if (_scrollController.hasClients) _scrollController.animateTo(_scrollController.position.maxScrollExtent, duration: const Duration(milliseconds: 300), curve: Curves.easeOut);
      });
    });

    _service.users.listen((u) => setState(() => _users = u));
    _service.typingUsers.listen((t) => setState(() => _typing = t));
    _service.connectionStatus.listen((s) => setState(() => _status = s));
    _service.errors.listen((e) { if (mounted) ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(e))); });

    _service.connect();

    _rgbController = AnimationController(vsync: this, duration: const Duration(seconds: 6))..repeat();

    _textController.addListener(() { _service.sendTyping(_textController.text.isNotEmpty); });
  }

  @override
  void dispose() {
    _rgbController.dispose();
    _service.disconnect();
    _service.dispose();
    _textController.dispose();
    _scrollController.dispose();
    super.dispose();
  }

  void _send() {
    final t = _textController.text.trim();
    if (t.isEmpty) return;
    _service.sendMessage(t);
    _textController.clear();
  }

  Color _hsv(double hue) => HSVColor.fromAHSV(1, hue % 360, 0.85, 1).toColor();

  Widget _connectionIndicator() {
    switch (_status) {
      case ConnectionStatus.connecting:
        return Row(children: [const Icon(Icons.wifi, color: Colors.orange, size: 16), const SizedBox(width: 6), const Text('Conectando', style: TextStyle(fontSize: 12))]);
      case ConnectionStatus.connected:
        return Row(children: [const Icon(Icons.wifi, color: Colors.greenAccent, size: 16), const SizedBox(width: 6), const Text('Conectado', style: TextStyle(fontSize: 12))]);
      case ConnectionStatus.disconnected:
      default:
        return Row(children: [const Icon(Icons.wifi_off, color: Colors.redAccent, size: 16), const SizedBox(width: 6), const Text('Desconectado', style: TextStyle(fontSize: 12))]);
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: Row(children: [
          const Icon(Icons.chat_bubble_outline, color: Colors.tealAccent),
          const SizedBox(width: 8),
          const Text('Chat Local', style: TextStyle(fontWeight: FontWeight.w600)),
          const Spacer(),
          _connectionIndicator(),
          const SizedBox(width: 12),
        ]),
      ),
      backgroundColor: const Color(0xFF0B0C0E),
      body: Column(children: [
        SizedBox(
          height: 72,
          child: ListView.separated(
            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
            scrollDirection: Axis.horizontal,
            itemCount: _users.length,
            separatorBuilder: (_, __) => const SizedBox(width: 12),
            itemBuilder: (context, i) {
              final u = _users[i];
              final isMe = u.name == _myName;
              return Column(children: [
                CircleAvatar(radius: 20, backgroundColor: isMe ? Colors.teal : Colors.grey.shade800, child: Text(u.name.isNotEmpty ? u.name[0] : '?')),
                const SizedBox(height: 6),
                SizedBox(width: 64, child: Text(u.name, style: const TextStyle(fontSize: 12), overflow: TextOverflow.ellipsis, textAlign: TextAlign.center)),
              ]);
            },
          ),
        ),

        const Divider(height: 1, color: Colors.transparent),

        Expanded(
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 12),
            child: ListView.builder(
              controller: _scrollController,
              itemCount: _messages.length,
              itemBuilder: (context, index) {
                final m = _messages[index];
                final mine = m.sender == _myName;
                return Padding(
                  padding: const EdgeInsets.symmetric(vertical: 6),
                  child: Row(mainAxisAlignment: mine ? MainAxisAlignment.end : MainAxisAlignment.start, children: [
                    Flexible(
                      child: Container(
                        decoration: BoxDecoration(color: mine ? Colors.teal.shade700 : Colors.grey.shade800, borderRadius: BorderRadius.circular(12), boxShadow: [BoxShadow(color: Colors.black.withOpacity(0.25), blurRadius: 6)]),
                        padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
                        child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
                          if (!mine) Text(m.sender, style: const TextStyle(fontWeight: FontWeight.bold, color: Colors.tealAccent)),
                          const SizedBox(height: 4),
                          Text(m.text, style: const TextStyle(color: Colors.white)),
                          const SizedBox(height: 6),
                          Text('${m.timestamp.hour.toString().padLeft(2,'0')}:${m.timestamp.minute.toString().padLeft(2,'0')}', style: TextStyle(fontSize: 11, color: Colors.grey.shade400)),
                        ]),
                      ),
                    )
                  ]),
                );
              },
            ),
          ),
        ),

        if (_typing.isNotEmpty) Padding(padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 6), child: Text('${_typing.join(', ')} está escribiendo...', style: TextStyle(color: Colors.grey.shade400, fontStyle: FontStyle.italic))),

        SafeArea(
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 12.0, vertical: 8),
            child: AnimatedBuilder(
              animation: _rgbController,
              builder: (context, child) {
                final hue = _rgbController.value * 360;
                final a = _hsv(hue);
                final b = _hsv(hue + 60);
                return Container(
                  decoration: BoxDecoration(borderRadius: BorderRadius.circular(32), border: Border.all(color: Color.lerp(a, b, 0.5)!, width: 2), boxShadow: [BoxShadow(color: a.withOpacity(0.12), blurRadius: 10), BoxShadow(color: b.withOpacity(0.06), blurRadius: 20)]),
                  padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 6),
                  child: Row(children: [
                    Expanded(child: TextField(controller: _textController, maxLines: 4, minLines: 1, style: const TextStyle(color: Colors.white), decoration: InputDecoration(border: InputBorder.none, hintText: 'Escribe un mensaje...', hintStyle: TextStyle(color: Colors.grey.shade500)))),
                    const SizedBox(width: 8),
                    GestureDetector(
                      onTap: _send,
                      child: Container(padding: const EdgeInsets.all(8), decoration: BoxDecoration(shape: BoxShape.circle, gradient: RadialGradient(colors: [a, b]), boxShadow: [BoxShadow(color: a.withOpacity(0.35), blurRadius: 12)]), child: const Icon(Icons.send, color: Colors.white)),
                    )
                  ]),
                );
              },
            ),
          ),
        ),
      ]),
    );
  }
}
