using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

internal class ChatServer
{
    private class ClientInfo
    {
        public TcpClient TcpClient { get; set; }
        public string Username { get; set; }
        public string RemoteEndPoint { get; set; }
        public IPAddress IpAddress { get; set; }
    }

    private readonly ConcurrentDictionary<string, ClientInfo> _connectedClients = new();
    private readonly int _tcpPort;
    private readonly int _udpPort;
    private readonly IPAddress _hostAddress;
    private TcpListener _tcpListener;
    private readonly CancellationTokenSource _shutdownToken = new();
    private bool _isRunning = true;

    private ChatServer(IPAddress hostIp, int tcpPort, int udpPort)
    {
        _hostAddress = hostIp;
        _tcpPort = tcpPort;
        _udpPort = udpPort;
    }

    static async Task Main(string[] args)
    {
        Console.OutputEncoding = Encoding.UTF8;

        Console.WriteLine("=== СЕРВЕР ЧАТА ===");

        Console.Write("IP-адрес сервера: ");
        string ipString = Console.ReadLine();
        IPAddress hostIp = IPAddress.Parse(ipString);

        Console.Write("Порт для TCP-соединений: ");
        int tcpPort = int.Parse(Console.ReadLine());

        Console.Write("Порт для UDP-оповещений: ");
        int udpPort = int.Parse(Console.ReadLine());

        if (!IsPortFree(tcpPort) || !IsPortFree(udpPort))
        {
            Console.WriteLine($"! Ошибка: порт {tcpPort} или {udpPort} уже используется.");
            return;
        }

        var server = new ChatServer(hostIp, tcpPort, udpPort);
        await server.StartAsync();
    }

    private async Task StartAsync()
    {
        _tcpListener = new TcpListener(_hostAddress, _tcpPort);
        _tcpListener.Start();
        Console.WriteLine($"\n>>> Сервер запущен: {_hostAddress}:{_tcpPort} (TCP)");
        Console.WriteLine($">>> UDP-оповещения на порт {_udpPort}");

        Console.CancelKeyPress += (s, e) =>
        {
            e.Cancel = true;
            Console.WriteLine("\n>>> Остановка сервера...");
            _shutdownToken.Cancel();
            _tcpListener.Stop();
        };

        try
        {
            while (!_shutdownToken.Token.IsCancellationRequested)
            {
                TcpClient newClient = await _tcpListener.AcceptTcpClientAsync();
                _ = Task.Run(() => HandleClientConnection(newClient, _shutdownToken.Token));
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine(">>> Сервер остановлен.");
        }
        finally
        {
            Stop();
        }
    }

    private async Task HandleClientConnection(TcpClient client, CancellationToken token)
    {
        string remoteKey = client.Client.RemoteEndPoint.ToString();
        IPAddress clientIp = ((IPEndPoint)client.Client.RemoteEndPoint).Address;

        NetworkStream stream = client.GetStream();
        byte[] readBuffer = new byte[4096];

        try
        {
            int bytesRead = await stream.ReadAsync(readBuffer, 0, readBuffer.Length, token);
            if (bytesRead == 0)
            {
                client.Close();
                return;
            }

            string username = Encoding.UTF8.GetString(readBuffer, 0, bytesRead);

            var clientInfo = new ClientInfo
            {
                TcpClient = client,
                Username = username,
                RemoteEndPoint = remoteKey,
                IpAddress = clientIp
            };

            _connectedClients.TryAdd(remoteKey, clientInfo);
            LogEvent($"Клиент {username} ({clientIp}) подключился (всего: {_connectedClients.Count})");
            NotifyClientsViaUdp($"{username} ({clientIp}) присоединился к чату");

            while (!token.IsCancellationRequested)
            {
                bytesRead = await stream.ReadAsync(readBuffer, 0, readBuffer.Length, token);
                if (bytesRead == 0) break;

                string incoming = Encoding.UTF8.GetString(readBuffer, 0, bytesRead);

                string text;
                if (incoming.StartsWith(username + ": "))
                    text = incoming.Substring(username.Length + 2);
                else
                    text = incoming;

                string outgoingMessage = $"{username} ({clientIp}): {text}";
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] <-- от {username} ({clientIp}): {text}");

                await BroadcastMessage(outgoingMessage, remoteKey);
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            LogEvent($"Ошибка: {ex.Message}");
        }
        finally
        {
            if (_connectedClients.TryRemove(remoteKey, out var removedClient))
            {
                LogEvent($"Клиент {removedClient.Username} отключился (осталось: {_connectedClients.Count})");
                NotifyClientsViaUdp($"{removedClient.Username} ({removedClient.IpAddress}) вышел из чата");
            }
            client.Close();
        }
    }

    private async Task BroadcastMessage(string message, string excludeKey)
    {
        byte[] payload = Encoding.UTF8.GetBytes(message);
        var forwardTasks = _connectedClients
            .Where(pair => pair.Key != excludeKey)
            .Select(async pair =>
            {
                try
                {
                    await pair.Value.TcpClient.GetStream().WriteAsync(payload, 0, payload.Length);
                }
                catch { }
            });

        await Task.WhenAll(forwardTasks);
    }

    private void NotifyClientsViaUdp(string text)
    {
        using UdpClient udpSender = new UdpClient();
        byte[] info = Encoding.UTF8.GetBytes(text);

        var distinctIps = _connectedClients.Values
            .Select(c => c.IpAddress)
            .Distinct();

        foreach (var ip in distinctIps)
        {
            try
            {
                IPEndPoint target = new IPEndPoint(ip, _udpPort);
                udpSender.Send(info, info.Length, target);
            }
            catch { }
        }
    }

    private static bool IsPortFree(int port)
    {
        IPGlobalProperties props = IPGlobalProperties.GetIPGlobalProperties();

        var tcpConnections = props.GetActiveTcpConnections();
        if (tcpConnections.Any(c => c.LocalEndPoint.Port == port))
            return false;

        var tcpListeners = props.GetActiveTcpListeners();
        if (tcpListeners.Any(ep => ep.Port == port))
            return false;

        return true;
    }

    private void LogEvent(string entry)
    {
        Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] # {entry}");
    }

    private void Stop()
    {
        _isRunning = false;
        foreach (var c in _connectedClients.Values)
            c.TcpClient?.Close();
        Console.WriteLine(">>> Все клиентские соединения закрыты.");
    }
}