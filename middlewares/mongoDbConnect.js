const path = require('path');
const mongoose = require("mongoose");
const Chat =  require(path.join(__dirname,'..','schemas', 'chat'));

require('dotenv').config();

const mongoDbConnect = async () => {
    try {
        if(process.env.MODE_ENV !== 'production'){
            mongoose.set('debug', true);
        }
        const connect = await mongoose.connect(process.env.MONGGO_DB_CONNECT_TO_MYCHAT)
            .then(()=>{
                console.log("몽고 DB 접속 성공");
            })
            .catch((err)=>{
                console.log(`몽고 DB 에러 : ${err}`);
            })
        
        mongoose.connection.on('error', (error)=>{
            console.log(`몽공디비 연결에러 ${error}`);
        });

        mongoose.connection.on('disconnected', ()=>{
            console.error('몽고디비 연결이 끓겼습니다. 연결을 재 시도합니다.');
            connect();
        })

    } catch (error) {
        console.error(error);
        throw error;
    }   
};

const saveChat = async(chat) =>{
       
    try{
        await Chat.create({
            room: chat.room,
            user: chat.user,
            userId: chat.userId,
            color: chat.color,
            from: chat.from,
            chatType: chat.chatType,
            chat: chat.chat,
        });
    }catch(err){
        console.log(err);
    }
}

module.exports = {mongoDbConnect, saveChat};