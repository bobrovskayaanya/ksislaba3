using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

internal class ChatClient
{
    private readonly string _username;
    private readonly IPAddress _localAddress;
    private readonly IPAddress _serverAddress;
    private readonly int _tcpPort;
    private readonly int _udpPort;
    private TcpClient _tcpClient;
    private UdpClient _udpClient;
    private NetworkStream _tcpStream;
    private bool _isRunning = true;

    private ChatClient(IPAddress localAddr, IPAddress serverAddr, string username, int tcpPort, int udpPort)
    {
        _localAddress = localAddr;
        _serverAddress = serverAddr;
        _username = username;
        _tcpPort = tcpPort;
        _udpPort = udpPort;
    }

    static async Task Main(string[] args)
    {
        Console.OutputEncoding = Encoding.UTF8;

        Console.WriteLine("=== КЛИЕНТ ЧАТА ===");
        Console.WriteLine("-- Ввод данных для подключения --");

        Console.Write("Ваше имя: ");
        string username = Console.ReadLine();

        Console.Write("Ваш локальный IP: ");
        IPAddress localAddr = IPAddress.Parse(Console.ReadLine());

        Console.Write("IP сервера: ");
        IPAddress serverAddr = IPAddress.Parse(Console.ReadLine());

        Console.Write("TCP-порт сервера: ");
        int tcpPort = int.Parse(Console.ReadLine());

        Console.Write("UDP-порт уведомлений: ");
        int udpPort = int.Parse(Console.ReadLine());

        var client = new ChatClient(localAddr, serverAddr, username, tcpPort, udpPort);
        await client.RunAsync();
    }

    private async Task RunAsync()
    {
        try
        {
            var localEndpoint = new IPEndPoint(_localAddress, 0);
            _tcpClient = new TcpClient(localEndpoint);

            Console.Write("Устанавливаю соединение с сервером...");
            await _tcpClient.ConnectAsync(_serverAddress, _tcpPort);
            Console.WriteLine(" готово.");

            _udpClient = new UdpClient(new IPEndPoint(_localAddress, _udpPort));
            _tcpStream = _tcpClient.GetStream();

            byte[] nameBuffer = Encoding.UTF8.GetBytes(_username);
            await _tcpStream.WriteAsync(nameBuffer, 0, nameBuffer.Length);

            _ = Task.Run(ListenForTcpMessages);
            _ = Task.Run(ListenForUdpNotifications);

            Console.WriteLine("\n--- Чат активен. Для выхода введите '/exit' ---");

            while (_isRunning)
            {
                Console.Write($"{_username}> ");
                string line = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(line)) continue;

                if (line.Equals("/exit", StringComparison.OrdinalIgnoreCase))
                {
                    Console.WriteLine(">>> Завершение...");
                    break;
                }

                string outgoing = $"{_username}: {line}";
                byte[] buffer = Encoding.UTF8.GetBytes(outgoing);
                await _tcpStream.WriteAsync(buffer, 0, buffer.Length);
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"\n! Ошибка: {ex.Message}");
        }
        finally
        {
            Stop();
        }
    }

    private async Task ListenForTcpMessages()
    {
        byte[] chunk = new byte[4096];
        try
        {
            while (_isRunning)
            {
                int received = await _tcpStream.ReadAsync(chunk, 0, chunk.Length);
                if (received == 0)
                {
                    Console.WriteLine("\n>>> Сервер разорвал связь.");
                    break;
                }

                string msg = Encoding.UTF8.GetString(chunk, 0, received);
                ClearCurrentLine();
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] {msg}");
                Console.Write($"{_username}> ");
            }
        }
        catch
        {
            if (_isRunning)
                Console.WriteLine("\n>>> Потеря соединения с сервером.");
        }
    }

    private async Task ListenForUdpNotifications()
    {
        try
        {
            while (_isRunning)
            {
                UdpReceiveResult res = await _udpClient.ReceiveAsync();
                string notice = Encoding.UTF8.GetString(res.Buffer);
                ClearCurrentLine();
                Console.WriteLine($"[УВЕДОМЛЕНИЕ] {notice}");
                Console.Write($"{_username}> ");
            }
        }
        catch { }
    }

    private void ClearCurrentLine()
    {
        Console.Write($"\r{new string(' ', Console.WindowWidth - 1)}\r");
    }

    private void Stop()
    {
        _isRunning = false;
        _tcpClient?.Close();
        _udpClient?.Close();
        Console.WriteLine(">>> Соединения закрыты.");
    }
}