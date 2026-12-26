export class ProtocolError extends Error{}
const resetReasons=new Set(['backend_unavailable','subscription_failed','invalid_backend_event','slow_consumer']);
const endReasons=new Set(['unauthenticated','forbidden','identity_changed','recheck_failed']);
// Both clients use the same control semantics and authoritative invalidation.
export function handleFrame(frame,{resync,onEvent,onState}){
 const value=frame.data;
 switch(frame.event){
 case 'broadcast':if(!value||typeof value!=='object'||Array.isArray(value))throw new ProtocolError('invalid broadcast');resync.request();onEvent(value);return 'event';
 case 'stream.ready':if(value?.replay!==false)throw new ProtocolError('invalid ready');resync.request();onState({status:'connected'});return 'ready';
 case 'stream.reset':if(!resetReasons.has(value?.reason))throw new ProtocolError('invalid reset');resync.request();onState({status:'reset',reason:value.reason});return 'retry';
 case 'stream.end':if(!endReasons.has(value?.reason))throw new ProtocolError('invalid end');return value.reason==='recheck_failed'?'retry':value.reason==='forbidden'?'access_required':'login_required';
 default:return 'ignore';
 }
}
