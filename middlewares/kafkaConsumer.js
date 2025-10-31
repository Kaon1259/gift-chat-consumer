const path = require('path');
const { Kafka } = require('kafkajs');
const {saveChat} = require(path.join(__dirname, 'mongoDbConnect'));
require('dotenv').config();

let started = false;
let subscribed = false;

const kafka = new Kafka({
    clientId: process.env.KAFKA_CLIENTID,
    brokers: process.env.KAFKA_BROKERS.split(',').map(b => b.trim()),
});

// 컨슈머 그룹 ID를 명시하여 컨슈머 인스턴스 생성
const consumer = kafka.consumer({ 
    groupId: process.env.KAFKA_CONSUMER_GROUP_ID 
});

/**
 * Kafka에 연결하고 특정 토픽을 구독하여 메시지를 처리합니다.
 */
async function runConsumer() {

    if(started) return;
    else started = true;

    //while(true){
        try {
            await consumer.connect();
            console.log('Kafka Consumer 연결 성공');

            if (!subscribed) {
                // 1. 토픽 구독
                // fromBeginning: true는 해당 그룹이 처음 메시지를 읽을 때 토픽의 가장 처음부터 읽기 시작함을 의미합니다.
                await consumer.subscribe({ 
                    topic: process.env.KAFKA_TOPIC_CHAT_REGISTRATION, 
                    fromBeginning: true 
                });
                console.log(`👂 토픽 '${process.env.KAFKA_TOPIC_CHAT_REGISTRATION}' 구독 시작 (그룹 ID: ${process.env.KAFKA_CONSUMER_GROUP_ID})`);
                subscribed = true;
            }

            // 2. 메시지 처리 로직 정의
            await consumer.run({
                // 메시지를 하나씩 받을 때마다 실행되는 함수
                eachMessage: async ({ topic, partition, message }) => {
                    
                    // 1. 메시지 값(value)을 Buffer에서 문자열로, 다시 JSON 객체로 변환
                    const messageValue = message.value ? message.value.toString() : '{}';
                    let chatData = {};
                    
                    try {
                        console.log(`runConsumer:`)
                        chatData = JSON.parse(messageValue);
                    } catch (e) {
                        console.error('JSON 파싱 오류: 유효하지 않은 메시지 형식', messageValue);
                        return; // 파싱 실패 시 처리 중단
                    }

                    console.log(`\n================== 이벤트 수신 ==================`);
                    console.log(`[토픽: ${topic} / 파티션: ${partition}] 오프셋: ${message.offset}`);
                    console.log(`키(Key): ${message.key ? message.key.toString() : 'N/A'}`);

                    
                    // 2. 실제 비즈니스 로직 실행 (예시)
                    console.log(`\n✨ 사용자 등록 이벤트 처리 시작:`);
                    console.log(`  > 채널: ${chatData.room}`);
                    console.log(`  > 유저닉: ${chatData.user}`);
                    console.log(`  > 유저아이디: ${chatData.userId}`);
                    console.log(`  > 유저컬러: ${chatData.color}`);
                    console.log(`  > 누구로부터: ${chatData.from}`);
                    console.log(`  > 채팅타입: ${chatData.chatType}`);
                    console.log(`  > 채팅내용: ${chatData.chat}`);
                     
                    try{
                        saveChat(chatData);
                    }catch(err){
                        console.log(`saveChat: ${err}`);
                    }
                    // ⚠️ 여기에 실제 데이터 처리 로직을 구현합니다.
                    // 예: 프로필 정보를 다른 NoSQL DB에 저장, 환영 이메일 발송 등
                    
                    console.log('==================================================');
                },
            });

        } catch (error) {
            console.error('Kafka Consumer 실행 중 치명적인 오류 발생:', error.message);
            // 오류 발생 시 컨슈머를 안전하게 종료
            try{await consumer.disconnect();}
            catch(err){ console.log(`consumer disconnect : ${err}`)}

            await new Promise(r => setTimeout(r, 5000));
        }
    }
//}

// Consumer는 서버처럼 계속 실행 상태를 유지해야 하므로, 함수를 호출합니다.
//runConsumer();

// 프로그램 종료 시(Ctrl+C) Consumer를 깔끔하게 종료
process.on('SIGINT', async () => {
    try {
        await consumer.disconnect();
        console.log('\n🔗 Consumer가 연결이 해제되고 종료되었습니다.');
        process.exit(0);
    } catch (e) {
        process.exit(1);
    }
});


module.exports = runConsumer