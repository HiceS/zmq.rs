use zeromq::{ReqSocket, SocketRecv, SocketSend};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    pretty_env_logger::init();
    
    let mut socket = ReqSocket::new();
    socket.connect("ws://127.0.0.1:5556").await?;
    println!("Connected to WebSocket server at ws://127.0.0.1:5556");

    for i in 0..5 {
        let message = format!("Hello WebSocket {}", i);
        println!("Sending: {}", message);
        socket.send(message.into()).await?;
        
        let response = socket.recv().await?;
        println!("Received response: {:?}", response);
    }
    
    println!("Test completed successfully!");
    Ok(())
}
