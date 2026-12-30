-- Single-instance Redis 7. Each invocation changes at most one task.
local tasks,pending,running,workers,seq,dirty,events,eventSeq,counts,legacy,oldCounter=unpack(KEYS)
local op,id,w=ARGV[1],ARGV[2],ARGV[3]
local call=redis.call
local function check(x) if not x then error("integrity") end end
local function valid(n,a,b)
  return type(n)=="number" and n>=a and n<=b and n==math.floor(n)
end
local function worker(s)
  return type(s)=="string" and #s<=64 and s:match("^[%w_.%-]+$")
end
local function text(s,n) return type(s)=="string" and #s<=n end
local function kind(k,t)
  local actual=call("TYPE",k).ok
  return actual=="none" or actual==t
end
local function num(s)
  local n=tonumber(s)
  check(valid(n,0,999999999999) and tostring(n)==s)
  return n
end
local function args(t)
  return text(t.name,128) and t.kind==1 and valid(t.first,0,1000000000)
    and valid(t.last,t.first,1000000000) and valid(t.chunk,1,10000000)
    and valid(t.priority,1,1000000) and valid(t.limit,1,100)
end
local function row(t)
  return {t.id,t.name,t.kind,t.first,t.last,t.chunk,t.priority,t.limit,t.attempts,
    t.preemptions,t.status,t.owner,t.cursor,t.result,t.progress,t.error,
    t.created,t.updated,t.deadline,t.generation}
end

local function percent(t,c)
  return math.floor((c-t.first)*100/(t.last-t.first+1))
end
local function execute()
  check(call("EXISTS",dirty,legacy,oldCounter)==0 and kind(tasks,"hash") and kind(workers,"hash")
    and kind(pending,"zset") and kind(running,"zset") and kind(seq,"string"))
  local count=call("HLEN",tasks)
  local wc=call("HLEN",workers)
  local qn,rn=call("ZCARD",pending),call("ZCARD",running)
  local sequence=num(call("GET",seq) or "0")
  check(count<=1024 and wc<=256 and sequence>=count and qn+rn<=count and rn<=wc)
  -- An absent queue must never turn into a healthy empty reply.
  local function sizes()
    return table.concat({call("HLEN",tasks),call("HLEN",workers),
      call("ZCARD",pending),call("ZCARD",running)},":")
  end
  local saved=call("GET",counts)
  local reserved=0
  if saved then
    local expected,slots=saved:match("^([%d:]+)|(%d+)$")
    check(expected==sizes())
    reserved=num(slots)
  else
    check(count==0 and wc==0)
  end
  check(reserved<=count*99 and sequence+reserved<=999999999999)
  local now=tonumber(call("TIME")[1])
  local ttl=tonumber(ARGV[4])
  check(valid(now,1,9999999999) and valid(ttl,1,3600))
  local function projection(key)
    local value=call("HGET",workers,key)
    if not value then return nil end
    check(#value<=512)
    local p=cjson.decode(value)
    check(worker(key) and text(p.id,32) and valid(p.seen,1,now)
      and valid(p.generation,0,1000000100) and (p.id~="" or p.generation==0))
    return p
  end
  local function read(key)
    local raw=call("HGET",tasks,key)
    check(raw and #raw<=8192)
    local t=cjson.decode(raw)
    check(args(t) and t.id==key and key:match("^task%-%d+$")
      and valid(num(key:sub(6)),1,count) and valid(t.attempts,0,t.limit)
      and valid(t.preemptions,0,1000000000) and valid(t.created,1,t.updated)
      and valid(t.updated,1,now) and valid(t.cursor,t.first,t.last+1)
      and valid(t.result,0,t.cursor-t.first) and valid(t.progress,0,100)
      and text(t.error,512) and valid(t.position,1,sequence))
    check(t.generation==t.attempts+t.preemptions and valid(t.grant,t.first,t.cursor)
      and (t.cursor==t.last+1 or (t.cursor-t.first)%t.chunk==0)
      and t.progress==percent(t,t.cursor))
    local member=string.format("%012d:",t.position)..key
    local q=call("ZSCORE",pending,member)
    local r=call("ZSCORE",running,key)
    if t.status=="RUNNING" then
      check(not q and worker(t.owner) and valid(t.deadline,1,10000003599)
        and tonumber(r)==t.deadline and t.attempts>0)
      local p=projection(t.owner)
      check(p.id==key and p.generation==t.generation)
    else
      check(not r and t.deadline==0 and t.owner=="")
      if t.status=="QUEUED" then
        check(tonumber(q)==-t.priority and t.attempts<t.limit)
      else
        check(not q and ((t.status=="DONE" and t.cursor==t.last+1)
          or (t.status=="FAILED" and t.attempts==t.limit)))
      end
    end
    return t,member
  end
  local function top()
    local member=call("ZRANGE",pending,0,0)[1]
    if not member then return nil end
    local t,expected=read(member:sub(14))
    check(t.status=="QUEUED" and member==expected)
    return t,member
  end
  if op=="audit" or op=="tasks" or op=="workers" then
    local q,r,out,positions,slots=0,0,{},{},0
    for _,key in ipairs(call("HKEYS",tasks)) do
      local t=read(key)
      check(not positions[t.position])
      positions[t.position]=true
      if t.status=="QUEUED" then q=q+1; slots=slots+t.limit-t.attempts-1 end
      if t.status=="RUNNING" then r=r+1; slots=slots+t.limit-t.attempts end
      if op=="tasks" then table.insert(out,row(t)) end
    end
    check(q==qn and r==rn and slots==reserved)
    for _,key in ipairs(call("HKEYS",workers)) do
      local p=projection(key)
      if p.id~="" then check(read(p.id).owner==key) end
      if op=="workers" then table.insert(out,{key,p.id,p.seen,p.generation}) end
    end
    return {"ok",out}
  end
  if op=="events" then
    local out={}
    for _,value in ipairs(call("LRANGE",events,0,tonumber(ARGV[5])-1)) do
      table.insert(out,cjson.decode(value))
    end
    return {"ok",out}
  end
  if op=="get" then
    if call("HEXISTS",tasks,id)==0 then return {"missing"} end
    return {"ok",row(read(id))}
  end

  local t,remove,add,release,event
  local result={"ok"}
  if op=="submit" then
    if count==1024 then return {"capacity"} end
    id="task-"..(count+1)
    check(call("HEXISTS",tasks,id)==0 and not call("ZSCORE",running,id))
    t={id=id,name=ARGV[5],kind=tonumber(ARGV[6]),first=tonumber(ARGV[7]),
       last=tonumber(ARGV[8]),chunk=tonumber(ARGV[9]),priority=tonumber(ARGV[10]),
       limit=tonumber(ARGV[11]),attempts=0,preemptions=0,owner="",deadline=0,
       cursor=tonumber(ARGV[7]),grant=tonumber(ARGV[7]),generation=0,result=0,progress=0,error="",created=now}
    if not args(t) then return {"invalid"} end
    reserved=reserved+t.limit-1
    add,event,result[2]=true,"SUBMIT",id
  elseif op=="lease" then
    if not worker(w) then return {"invalid"} end
    local p=projection(w)
    if p and p.id~="" then
      check(read(p.id).owner==w)
      return {"busy"}
    end
    t,remove=top()
    if not t then return {"empty"} end
    if not p and wc==256 then return {"capacity"} end
    id=t.id
    if t.generation>=1000000100 then return {"capacity"} end
    t.generation,t.grant=t.generation+1,t.cursor
    t.attempts=t.attempts+1
    t.status,t.owner,t.deadline,t.error="RUNNING",w,now+ttl,""
    event="LEASE"
  else
    if op=="expire" then
      id=call("ZRANGEBYSCORE",running,"-inf",now,"LIMIT",0,1)[1]
      if not id then return {"empty"} end
      t=read(id)
      check(t.status=="RUNNING" and t.deadline<=now)
      w=t.owner
    else
      if not worker(w) then return {"invalid"} end
      if call("HEXISTS",tasks,id)==0 then return {"missing"} end
      t=read(id)
      if t.status~="RUNNING" or t.owner~=w or now>=t.deadline
        or ARGV[5]~=tostring(t.generation) then return {"stale"} end
    end
    if op=="heartbeat" then
      t.deadline=now+ttl
    elseif op=="checkpoint" then
      local c,v,p=tonumber(ARGV[6]),tonumber(ARGV[7]),tonumber(ARGV[8])
      if not valid(c,t.cursor,t.last+1) or not valid(v,t.result,t.result+c-t.cursor)
        or p~=percent(t,c) then return {"invalid"} end
      if c==t.cursor then
        if c==t.grant then return {"invalid"} end
        return {"ok"}  -- Identical replay, no renewal, event or additional credit.
      end
      if c~=math.min(t.cursor+t.chunk,t.last+1) then return {"invalid"} end
      t.cursor,t.result,t.progress=c,v,p
      event="CHECKPOINT"
    else
      release=true
      if op=="preempt" then
        if t.cursor==t.grant or t.cursor==t.last+1 then return {"continue"} end
        local other=top()
        if not other or other.priority<=t.priority then return {"continue"} end
        if t.preemptions>=1000000000 then return {"capacity"} end
        t.attempts,t.preemptions=t.attempts-1,t.preemptions+1
        add,event,result[2]=true,"PREEMPT",other.priority
      elseif op=="complete" then
        if ARGV[6]~=tostring(t.result) or t.cursor~=t.last+1 then return {"invalid"} end
        reserved=reserved-(t.limit-t.attempts)
        t.status,t.progress,t.error,event="DONE",100,"","DONE"
      elseif op=="fail" or op=="expire" then
        t.error=op=="expire" and "lease expired" or ARGV[6]
        if not text(t.error,512) then return {"invalid"} end
        add=t.attempts<t.limit
        if add then reserved=reserved-1 end
        t.status,event="FAILED",add and "RETRY" or "FAILED"
        result[2]=add and 1 or 0
      else return {"invalid"} end
      t.owner,t.deadline="",0
    end
  end
  if add then
    if sequence+reserved>=999999999999 then return {"capacity"} end
    sequence=sequence+1
    t.status,t.position="QUEUED",sequence
    add=string.format("%012d:",sequence)..id
    check(not call("ZSCORE",pending,add))
  end
  check(reserved>=0)
  t.updated=now
  local record=cjson.encode(t)
  check(#record<=8192)
  local view=cjson.encode({id=release and "" or id,seen=now,generation=release and 0 or t.generation})
  if op=="lease" then result[2]=row(t) end

  -- All predictable rejections precede this point. Runtime faults leave a latch.
  call("SET",dirty,id)
  if remove then check(call("ZREM",pending,remove)==1) end
  if release then check(call("ZREM",running,id)==1) end
  call("HSET",tasks,id,record)
  if add then
    call("SET",seq,string.format("%.0f",sequence))
    check(call("ZADD",pending,-t.priority,add)==1)
  end
  if t.status=="RUNNING" then call("ZADD",running,t.deadline,id) end
  if w~="" then call("HSET",workers,w,view) end
  call("SET",counts,sizes().."|"..reserved)
  check(call("DEL",dirty)==1)
  -- Droppable diagnostics cannot change the authoritative decision.
  if event then
    pcall(function()
      local n=call("INCR",eventSeq)
      check(valid(n,1,999999999999))
      call("LPUSH",events,cjson.encode({n,now,event,id,w,t.error}))
      call("LTRIM",events,0,199)
    end)
  end
  return result
end
local ok,reply=pcall(execute)
if not ok then return {"integrity"} end
return reply
