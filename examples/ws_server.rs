use zeromq::{RepSocket, SocketRecv, SocketSend};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    pretty_env_logger::init();
    
    let mut socket = RepSocket::new();
    socket.bind("ws://127.0.0.1:5556").await?;
    println!("WebSocket server listening on ws://127.0.0.1:5556");

    loop {
        let message = socket.recv().await?;
        println!("Received: {:?}", message);
        
        socket.send(message).await?;
        println!("Echoed message back");
    }
}
