'use strict';

const statsInterval=500;
let workerToken='';

function dsmToken(){
    if(typeof window==='undefined')return workerToken;
    try{
        const desktop=window.parent;
        return desktop.SYNO?.SDS?.Session?.SynoToken || desktop._S?.('SynoToken') || '';
    }catch{
        return '';
    }
}

function validReply(action,result){
    if(typeof result?.Error==='string' && result.Error)return true;
    if(action==='diagnostics')return result?.State===null && result.Error==='';
    const snapshot=result?.State;
    if(action==='monitor')return snapshot?.Monitor!=null;
    if(snapshot?.Stats==null || snapshot.Details==null)return false;
    return action==='stats' || (snapshot.Device?.Name && Array.isArray(snapshot.Devices) && snapshot.Current!=null);
}

function traceLine(line,stored=false){
    if(line==null || line.length>220)return null;
    const [stamp,operation,stage,...times]=line.split(',');
    if(/^\d{1,15}$/.test(stamp)===false || times.length!==(stored?9:7) ||
        times.some(n=>/^(?:-1|\d{1,12})$/.test(n)===false))return null;
    if(['unknown','status','monitor','stats','apply','rollback','confirm','forget','diagnostics'].includes(operation)===false)return null;
    if(/^(?:ok|privileges|request|auth(?:-(?:no-cookie|timeout|exit|missing|denied|failed|closed|refused|empty|format|groups|not-admin))?|decode|adapter|service-error|encode|(?:connect|send|receive)-(?:timeout|denied|missing|refused|closed|failed))$/.test(stage)===false)return null;
    return line;
}

async function adapterRequest(action,device,changes={},signal,history=false,collect=false){
    const started=performance.now();
    const elapsed=()=>Math.round(performance.now()-started);
    const token=dsmToken();
    const headers={'Content-Type':'application/json','X-USB-LAN':'1'};
    if(token)headers['X-SYNO-TOKEN']=token;
    let response, text, decoded='', bytes=0, chunks=0, readError, headersAt, firstByte, partial;
    try{
        response=await fetch('api.cgi',{method:'POST',signal,headers,credentials:'same-origin',mode:'same-origin',redirect:'error',
            body:JSON.stringify({Action:action,Changes:changes,Port:device.Name,Index:device.Index,History:history})});
        headersAt=elapsed();
        const reader=response.body?.getReader();
        const decoder=new TextDecoder();
        if(reader){
            for(;;){
                const chunk=await reader.read();
                if(chunk.done)break;
                if(chunks===0)firstByte=elapsed();
                chunks++;
                bytes+=chunk.value.byteLength;
                decoded+=decoder.decode(chunk.value,{stream:true});
            }
            text=(decoded+decoder.decode()).trim();
        }else{
            const body=await response.arrayBuffer();
            bytes=body.byteLength;
            text=decoder.decode(body).trim();
        }
    }catch(error){
        readError=['TypeError','RangeError','AbortError','NetworkError','TimeoutError'].includes(error?.name)?error.name:'other';
        if(response==null)return {failure:{action,reason:'network',readError,elapsed:elapsed()}};
        if(bytes>0){
            try{
                partial=validReply(action,JSON.parse(decoded))?'complete reply':'other JSON';
            }catch{
                partial=['{','['].includes(decoded.trimStart()[0])?'incomplete or invalid JSON':'other';
            }
        }
    }
    let reason='unreadable', code, result;
    if(text!=null){
        try{
            const parsed=JSON.parse(text);
            if(response.ok && validReply(action,parsed)){
                if(collect===false && (parsed.Error==null || parsed.Error===''))return {result:parsed};
                result=parsed;
                reason=parsed.Error?'service-error':'ok';
            }else{
                reason=response.ok?'unexpected-json':'http-json';
                if(Number.isSafeInteger(parsed?.error?.code))code=parsed.error.code;
            }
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
    const length=name=>{
        const header=response.headers.get(name);
        return /^\d{1,12}$/.test(header)?Number(header):null;
    };
    const encoding=response.headers.get('Content-Encoding')?.toLowerCase();
    const tokenState=response.headers.get('X-USB-LAN-Token-State');
    const details={action,reason,code,tokenSent:Boolean(token),tokenState:['present','missing'].includes(tokenState)?tokenState:'unknown',contentType,httpStatus:response.status,redirected:response.redirected,bytes,
        readError,partial,chunks,firstByte,headersAt,elapsed:elapsed(),trace:traceLine(response.headers.get('X-USB-LAN-Trace')),
        jsonBytes:length('X-USB-LAN-JSON-Bytes'),contentLength:length('Content-Length'),
        encoding:['gzip','br','deflate','zstd','identity'].includes(encoding)?encoding:encoding?'other':'missing'};
    if(action==='diagnostics'){
        const recent=response.headers.get('X-USB-LAN-Recent') || (typeof result?.Recent==='string'?result.Recent:null);
        details.recent=['empty','busy','unavailable'].includes(recent)?recent:
            recent?.split(';',8).filter(line=>traceLine(line,true)).join('\n') || 'missing';
    }
    return reason==='ok'?{result,details}:{result,failure:details};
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
    self.onmessage=({data:{device,token}})=>{
        workerToken=token;
        if(device)pollStatistics(device,snapshot=>self.postMessage(snapshot));
    };
}
