use bson::{doc, Document};
use std::io::{self, Cursor, Read};

pub const OP_REPLY: i32 = 1;
pub const OP_QUERY: i32 = 2004;
pub const OP_MSG: i32 = 2013;

#[derive(Debug, Clone)]
pub struct MsgHeader {
    pub message_length: i32,
    pub request_id: i32,
    pub response_to: i32,
    pub op_code: i32,
}

#[derive(Debug, Clone)]
pub struct OpMsg {
    pub header: MsgHeader,
    pub flags: u32,
    pub body: Document,
    pub document_sequences: Vec<(String, Vec<Document>)>,
}

#[derive(Debug, Clone)]
pub struct OpQuery {
    pub header: MsgHeader,
    pub flags: i32,
    pub full_collection_name: String,
    pub number_to_skip: i32,
    pub number_to_return: i32,
    pub query: Document,
}

#[derive(Debug, Clone)]
pub enum ClientMessage {
    Msg(OpMsg),
    Query(OpQuery),
    Unknown { header: MsgHeader },
}

pub fn read_cstring(cursor: &mut Cursor<&[u8]>) -> io::Result<String> {
    let mut bytes = Vec::new();
    loop {
        let mut buf = [0u8; 1];
        cursor.read_exact(&mut buf)?;
        if buf[0] == 0 {
            break;
        }
        bytes.push(buf[0]);
    }
    String::from_utf8(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

pub fn parse_header(src: &[u8]) -> io::Result<MsgHeader> {
    if src.len() < 16 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "message header too short",
        ));
    }
    let message_length = i32::from_le_bytes(src[0..4].try_into().unwrap());
    let request_id = i32::from_le_bytes(src[4..8].try_into().unwrap());
    let response_to = i32::from_le_bytes(src[8..12].try_into().unwrap());
    let op_code = i32::from_le_bytes(src[12..16].try_into().unwrap());
    Ok(MsgHeader {
        message_length,
        request_id,
        response_to,
        op_code,
    })
}

pub fn parse_message(src: &[u8]) -> io::Result<ClientMessage> {
    let header = parse_header(src)?;
    let total = header.message_length as usize;
    if src.len() < total || total < 16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "incomplete message",
        ));
    }
    let payload = &src[16..total];
    match header.op_code {
        OP_MSG => parse_op_msg(header, payload),
        OP_QUERY => parse_op_query(header, payload),
        _ => Ok(ClientMessage::Unknown { header }),
    }
}

fn parse_op_msg(header: MsgHeader, payload: &[u8]) -> io::Result<ClientMessage> {
    if payload.len() < 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "OP_MSG payload too short",
        ));
    }
    let flags = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let checksum_present = (flags & 0x1) != 0;
    let usable_len = if checksum_present && payload.len() >= 8 {
        payload.len() - 4
    } else {
        payload.len()
    };

    let mut pos: usize = 4;
    let mut body: Option<Document> = None;
    let mut document_sequences: Vec<(String, Vec<Document>)> = Vec::new();

    while pos < usable_len {
        let kind = payload[pos];
        pos += 1;
        match kind {
            0 => {
                if pos + 4 > payload.len() {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated body"));
                }
                let doc_len = i32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
                if pos + doc_len > payload.len() {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated body doc"));
                }
                let doc = Document::from_reader(&mut Cursor::new(&payload[pos..pos + doc_len]))
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                if body.is_none() {
                    body = Some(doc);
                }
                pos += doc_len;
            }
            1 => {
                if pos + 4 > payload.len() {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated section"));
                }
                let section_len =
                    i32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
                if section_len < 4 || pos + section_len > payload.len() {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "bad section len"));
                }
                let section_end = pos + section_len;
                let mut c = Cursor::new(&payload[pos + 4..section_end]);
                let identifier = read_cstring(&mut c)?;
                let mut docs = Vec::new();
                let mut inner = (c.position() as usize) + (pos + 4);
                while inner < section_end {
                    if inner + 4 > section_end {
                        break;
                    }
                    let dlen = i32::from_le_bytes(payload[inner..inner + 4].try_into().unwrap()) as usize;
                    if dlen < 5 || inner + dlen > section_end {
                        break;
                    }
                    let d = Document::from_reader(&mut Cursor::new(&payload[inner..inner + dlen]))
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    docs.push(d);
                    inner += dlen;
                }
                document_sequences.push((identifier, docs));
                pos = section_end;
            }
            _ => {
                // Unknown section kind; stop parsing to be safe.
                break;
            }
        }
    }

    let body = body.unwrap_or_else(Document::new);
    Ok(ClientMessage::Msg(OpMsg {
        header,
        flags,
        body,
        document_sequences,
    }))
}

fn parse_op_query(header: MsgHeader, payload: &[u8]) -> io::Result<ClientMessage> {
    let mut cursor = Cursor::new(payload);
    let mut buf4 = [0u8; 4];
    cursor.read_exact(&mut buf4)?;
    let flags = i32::from_le_bytes(buf4);
    let full_collection_name = read_cstring(&mut cursor)?;
    cursor.read_exact(&mut buf4)?;
    let number_to_skip = i32::from_le_bytes(buf4);
    cursor.read_exact(&mut buf4)?;
    let number_to_return = i32::from_le_bytes(buf4);

    let remaining = &payload[(cursor.position() as usize)..];
    let query = if remaining.len() >= 5 {
        let doc_len = i32::from_le_bytes(remaining[0..4].try_into().unwrap()) as usize;
        if remaining.len() >= doc_len {
            Document::from_reader(&mut Cursor::new(&remaining[..doc_len]))
                .unwrap_or_else(|_| doc! {})
        } else {
            doc! {}
        }
    } else {
        doc! {}
    };

    Ok(ClientMessage::Query(OpQuery {
        header,
        flags,
        full_collection_name,
        number_to_skip,
        number_to_return,
        query,
    }))
}

pub fn encode_op_msg(request_id: i32, response_to: i32, doc: &Document) -> io::Result<Vec<u8>> {
    let mut body_buf: Vec<u8> = Vec::new();
    doc.to_writer(&mut body_buf)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    // flagBits (0) + section kind (0) + body
    let message_length: i32 = 16 + 4 + 1 + (body_buf.len() as i32);
    let mut out = Vec::with_capacity(message_length as usize);
    out.extend_from_slice(&message_length.to_le_bytes());
    out.extend_from_slice(&request_id.to_le_bytes());
    out.extend_from_slice(&response_to.to_le_bytes());
    out.extend_from_slice(&OP_MSG.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes()); // flagBits
    out.push(0u8); // section kind 0
    out.extend_from_slice(&body_buf);
    Ok(out)
}

pub fn encode_op_reply(request_id: i32, response_to: i32, doc: &Document) -> io::Result<Vec<u8>> {
    let mut body_buf: Vec<u8> = Vec::new();
    doc.to_writer(&mut body_buf)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    // header(16) + flags(4) + cursorID(8) + startingFrom(4) + numberReturned(4) + doc
    let message_length: i32 = 16 + 20 + (body_buf.len() as i32);
    let mut out = Vec::with_capacity(message_length as usize);
    out.extend_from_slice(&message_length.to_le_bytes());
    out.extend_from_slice(&request_id.to_le_bytes());
    out.extend_from_slice(&response_to.to_le_bytes());
    out.extend_from_slice(&OP_REPLY.to_le_bytes());
    out.extend_from_slice(&0i32.to_le_bytes()); // responseFlags
    out.extend_from_slice(&0i64.to_le_bytes()); // cursorID
    out.extend_from_slice(&0i32.to_le_bytes()); // startingFrom
    out.extend_from_slice(&1i32.to_le_bytes()); // numberReturned
    out.extend_from_slice(&body_buf);
    Ok(out)
}
