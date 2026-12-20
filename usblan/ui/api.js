'use strict';

const statsInterval=500;

function validReply(action,result){
    if(typeof result?.Error==='string' && result.Error)return true;
    const snapshot=result?.State;
    if(action==='monitor')return snapshot?.Monitor!=null;
    if(snapshot?.Stats==null || snapshot.Details==null)return false;
    return action==='stats' || (snapshot.Device?.Name && Array.isArray(snapshot.Devices) && snapshot.Current!=null);
}

async function adapterRequest(action,device,changes={},signal,history=false){
    let response, body;
    try{
        response=await fetch('api.cgi',{method:'POST',signal,headers:{'Content-Type':'application/json','X-USB-LAN':'1'},
            body:JSON.stringify({Action:action,Changes:changes,Port:device.Name,Index:device.Index,History:history})});
        body=await response.arrayBuffer();
    }catch{
        if(response==null)return {failure:{action,reason:'network'}};
    }
    let reason='unreadable', code;
    if(body!=null){
        const text=new TextDecoder().decode(body).trim();
        try{
            const result=JSON.parse(text);
            if(response.ok && validReply(action,result))return {result};
            reason=response.ok?'unexpected-json':'http-json';
            if(Number.isSafeInteger(result?.error?.code))code=result.error.code;
        }catch{
            if(text==='')reason='empty';
            else if(/^<(?:!doctype\s+html|html|head|body|title|form)\b/i.test(text))reason='html';
            else if(text.includes('\0'))reason='binary';
            else if(text.startsWith('{') || text.startsWith('['))reason='invalid-json';
            else reason='text';
        }
    }
    const mime=response.headers.get('Content-Type')?.split(';')[0].trim().toLowerCase();
    const knownTypes=['application/json','application/problem+json','text/html','text/plain','text/xml','application/xml','application/octet-stream'];
    const contentType=knownTypes.includes(mime)?mime:mime?'other':'missing';
    return {failure:{action,reason,code,contentType,httpStatus:response.status,redirected:response.redirected,bytes:body?.byteLength}};
}

function pollStatistics(device,receive){
    const request=new AbortController();
    let timer, lastSuccess;
    async function refresh(){
        const next=performance.now()+statsInterval;
        const history=lastSuccess==null || performance.now()-lastSuccess>statsInterval*1.5;
        const response=await adapterRequest('stats',device,{},request.signal,history);
        if(request.signal.aborted)return;
        if(response.result?.State)lastSuccess=performance.now();
        timer=setTimeout(refresh,Math.max(0,next-performance.now()));
        receive({...response,receivedAt:performance.timeOrigin+performance.now()});
    }
    refresh();
    return ()=>{
        clearTimeout(timer);
        request.abort();
    };
}

if(typeof WorkerGlobalScope!=='undefined'){
    self.onmessage=({data:{device}})=>pollStatistics(device,snapshot=>self.postMessage(snapshot));
}
