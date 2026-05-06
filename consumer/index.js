const {Kafka} = require('kafkajs');
const fs = require('fs');
const path = require('path');


const kafka = new Kafka({
    clientId:'orders-consumer',
    brokers:['localhost:9092','localhost:9093']
});

const consumer = kafka.consumer({groupId:'orders-group'});

async function run()
{
    await consumer.connect();
    await consumer.subscribe({topic:'orders',fromBeginning:true});
    
    const logFilePath = path.join(__dirname, 'consumer.log');

    await consumer.run({
        eachMessage:({message,partition}) => {
            const logLine = `received message: ${message.value} from partition: ${partition}\n`;
            fs.appendFile(logFilePath, logLine, (err) => {
                if (err) {
                    console.error('failed to write consumer log', err);
                }
            });
        }
    })
}

run();