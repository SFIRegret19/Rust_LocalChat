use clap::{Parser, Subcommand};
use colored::Colorize;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::broadcast,
};

/// Консольный чат (Клиент + Сервер)
#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Запустить режим сервера
    Server {
        /// Порт для прослушивания
        #[arg(short, long, default_value_t = 8080)]
        port: u16,
    },
    /// Запустить режим клиента
    Client {
        /// Адрес сервера
        #[arg(short, long, default_value = "127.0.0.1:8080")]
        address: String,

        /// Имя пользователя
        #[arg(short, long)]
        username: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Server { port } => {
            run_server(port).await?;
        }
        Commands::Client { address, username } => {
            run_client(address, username).await?;
        }
    }

    Ok(())
}

/// Логика сервера
async fn run_server(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let addr = format!("0.0.0.0:{}", port);
    let listener = TcpListener::bind(&addr).await?;
    
    // Канал для рассылки сообщений (broadcast)
    let (tx, _rx) = broadcast::channel::<String>(100);

    println!("Сервер запущен на: {}", addr.green());

    loop {
        // Ожидаем новое подключение
        let (mut socket, addr) = listener.accept().await?;
        println!("Новое подключение: {}", addr);

        let tx = tx.clone();
        let mut rx = tx.subscribe();

        // Запускаем отдельную задачу (task) для каждого клиента
        tokio::spawn(async move {
            let (reader, mut writer) = socket.split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();

            loop {
                tokio::select! {
                    // Читаем данные от клиента и рассылаем их всем
                    result = reader.read_line(&mut line) => {
                        if result.unwrap_or(0) == 0 {
                            break; 
                        }
                        let msg = line.trim().to_string();
                        println!("Получено: {}", msg); 
                        
                        let _ = tx.send(msg);
                        line.clear();
                    }
                    // Получаем данные из общего канала и отправляем этому клиенту
                    result = rx.recv() => {
                        if let Ok(msg) = result {
                            if let Err(_) = writer.write_all(format!("{}\n", msg).as_bytes()).await {
                                break;
                            }
                        }
                    }
                }
            }
            println!("Клиент {} отключился", addr);
        });
    }
}

/// Логика клиента
async fn run_client(address: String, username: String) -> Result<(), Box<dyn std::error::Error>> {
    println!("Подключение к {} как {}...", address.yellow(), username.cyan());
    
    let socket = match TcpStream::connect(&address).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Не удалось подключиться к серверу: {}", e);
            return Ok(());
        }
    };

    println!("{}", "Успешное подключение! Пишите сообщения и жмите Enter.".green());

    let (reader, mut writer) = socket.into_split();

    // Чтениие сообщений с сервера и вывод в консоль
    let username_cloned = username.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(reader);
        let mut line = String::new();

        while let Ok(bytes) = reader.read_line(&mut line).await {
            if bytes == 0 {
                println!("Сервер закрыл соединение.");
                std::process::exit(0);
            }
            
            let msg = line.trim();
            
            // Логика подсветки
            let mention = format!("@{}", username_cloned);
            if msg.contains(&mention) {
                // Если сообщение содержит @username, выводим красным и жирным
                println!("{}", msg.red().bold());
            } else {
                println!("{}", msg);
            }
            
            line.clear();
        }
    });

    // Основной поток читает ввод пользователя и отправляет на сервер
    let mut stdin = BufReader::new(tokio::io::stdin());
    let mut input = String::new();

    loop {
        input.clear();
        let bytes = stdin.read_line(&mut input).await?;
        if bytes == 0 {
            break;
        }

        let formatted_msg = format!("{}: {}", username.bold().blue(), input.trim());
        writer.write_all(format!("{}\n", formatted_msg).as_bytes()).await?;
    }

    Ok(())
}