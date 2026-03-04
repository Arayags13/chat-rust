use tokio::{
    net::TcpListener,
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::{mpsc, Mutex},
};
use std::collections::HashMap;
use std::sync::Arc;
use std::fs::OpenOptions;
use std::io::Write as IoWrite;

// --- CONFIGURACIÓN DE COLORES ANSI ---
const CLR_RESET: &str = "\x1b[0m";
const CLR_YELLOW: &str = "\x1b[33m";
const CLR_CYAN: &str = "\x1b[36m";
const CLR_WHITE: &str = "\x1b[37m";

type Usuarios = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<String>>>>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    let usuarios: Usuarios = Arc::new(Mutex::new(HashMap::new()));

    println!("🚀 Servidor de Chat con Colores iniciado en 127.0.0.1:8080");

    loop {
        let (mut socket, _) = listener.accept().await?;
        let usuarios_map = Arc::clone(&usuarios);

        tokio::spawn(async move {
            let (reader, mut writer) = socket.split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();

            // 1. REGISTRO DE USUARIO
            writer.write_all(b"Introduce tu nombre: ").await.unwrap();
            let username = match reader.read_line(&mut line).await {
                Ok(_) => line.trim().to_string(),
                Err(_) => return,
            };
            line.clear();

            let (tx_personal, mut rx_personal) = mpsc::unbounded_channel::<String>();
            {
                let mut map = usuarios_map.lock().await;
                map.insert(username.clone(), tx_personal);
            }

            broadcast_system_msg(&usuarios_map, format!("*** {} se ha unido ***", username)).await;

            loop {
                tokio::select! {
                    res = reader.read_line(&mut line) => {
                        if res.unwrap_or(0) == 0 { break; } 
                        let input = line.trim().to_string();

                        if input.starts_with("/msg ") {
                            let partes: Vec<&str> = input.splitn(3, ' ').collect();
                            if partes.len() == 3 {
                                let destino = partes[1];
                                let msg_txt = partes[2];
                                
                                let map = usuarios_map.lock().await;
                                if let Some(target_tx) = map.get(destino) {
                                    // Mensaje Privado: Color Cian
                                    let _ = target_tx.send(format!("{}[Privado de {}]: {}{}", CLR_CYAN, username, msg_txt, CLR_RESET));
                                    let _ = writer.write_all(format!("{}Has enviado a {}: {}{}\n", CLR_CYAN, destino, msg_txt, CLR_RESET).as_bytes()).await;
                                } else {
                                    let _ = writer.write_all(b"Usuario no encontrado.\n").await;
                                }
                            }
                        } else {
                            // --- CORRECCIÓN DE COLORES EN MENSAJE GLOBAL ---
                            // Nombre en CIAN, mensaje en BLANCO, y RESET al final
                            let msg_global = format!(
                                "{}{}{}: {}{}{}", 
                                CLR_CYAN, username, CLR_RESET, 
                                CLR_WHITE, input, CLR_RESET
                            );
                            
                            broadcast_msg(&usuarios_map, msg_global, &username).await;
                            
                            if let Ok(mut file) = OpenOptions::new().append(true).create(true).open("chat_log.txt") {
                                let _ = writeln!(file, "{}: {}", username, input);
                            }
                        }
                        line.clear();
                    }
                    Some(msg) = rx_personal.recv() => {
                        let _ = writer.write_all(format!("{}\n", msg).as_bytes()).await;
                    }
                }
            }

            {
                let mut map = usuarios_map.lock().await;
                map.remove(&username);
            }
            broadcast_system_msg(&usuarios_map, format!("*** {} ha salido ***", username)).await;
        });
    }
}

async fn broadcast_system_msg(usuarios: &Usuarios, msg: String) {
    let msg_styled = format!("{}{}{}", CLR_YELLOW, msg, CLR_RESET);
    let map = usuarios.lock().await;
    for tx in map.values() {
        let _ = tx.send(msg_styled.clone());
    }
}

async fn broadcast_msg(usuarios: &Usuarios, msg: String, autor: &str) {
    let map = usuarios.lock().await;
    for (nombre, tx) in map.iter() {
        if nombre != autor {
            let _ = tx.send(msg.clone());
        }
    }
}