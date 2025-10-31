const express = require('express');
const app = express();
const session = require('express-session');
const morgan = require('morgan');
const cookieParser = require('cookie-parser');
const path = require('path');
const redisClient = require(path.join(__dirname, 'middlewares', 'redisStorage'));
const {mongoDbConnect} = require(path.join(__dirname,'middlewares', 'mongoDbConnect'));
const runConsumer = require(path.join(__dirname,'middlewares', 'kafkaConsumer'));

require('dotenv').config();
app.set('port', process.env.PORT || 8005);
app.set('cookieSecret', process.env.COOKIE_SECRET);

//middleware 등록
app.use(morgan('dev'));
app.use(express.json());
app.use(express.urlencoded({extended:false}));
app.use(cookieParser(app.get('cookieSecret')));

//before router...
app.use((req, res, next)=>{
    console.log(`router before`)
    next();
});

//index router,....
//app.use('/', require('./routes'));

//after routing
app.use((req, res, next)=>{
    const error = new Error(`${req.method} ${req.url} 라우터가 없습니다.`);
    error.status = 404;
    next(error);
});

//error routing
app.use((err, req, res, next)=>{
    res.locals.message = req.message;
    res.locals.error = process.env.MODE_ENV !== 'production' ? err : {};
    res.status(err.status || 500);
    res.render('error', {title: '에러'});
});

//express server listening
const server = app.listen(app.get('port'), ()=>{
    console.log(`${app.get('port')} 포트에서 대기중`)
})
.on('close', ()=>{
    console.log(`${app.get('port')} 포트 Close`)
})
.on('error', (err)=>{
    console.log(`${app.get('port')} : error : ${err}`)
});

mongoDbConnect();
//app.set('redisClient', redisClient);
runConsumer();
