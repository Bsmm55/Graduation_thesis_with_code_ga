class Task:
    def __init__(self, task_id, data_size=1):
        """
        task_id: 当前任务 id
        modules: 参与该任务的模块对象集合
        connections: 记录模块之间连接关系（有向），存 Module 对象
        """
        self.task_id = task_id
        self.modules = set()  # 存放 Module 对象
        self.connections = []  # list of dicts
        self.data_size = data_size  # ⭐ 新增：任务待处理数据量（多少个数据）
        self.input_modules = []  # 输入模块列表
        self.output_modules = []  # 输出模块列表
        self.result = []    # 存放任务划分结果

    def add_module(self, module):
        """将模块加入任务（传 Module 实例）"""
        self.modules.add(module)

    def add_connection(self, src_module, src_port, dst_module, dst_port):
        """添加有向连接"""
        if src_module not in self.modules or dst_module not in self.modules:
            raise ValueError("连接涉及的模块必须先加入 Task")

        self.connections.append({
            "src": src_module,
            "src_port": src_port,
            "dst": dst_module,
            "dst_port": dst_port
        })

    def remove_connection(self, src_module, src_port, dst_module, dst_port):
        """删除一条连接关系"""
        before = len(self.connections)
        self.connections = [
            c for c in self.connections if not (
                c["src"] == src_module and
                c["src_port"] == src_port and
                c["dst"] == dst_module and
                c["dst_port"] == dst_port
            )
        ]
        return before - len(self.connections)

    def get_graph_edges(self):
        """返回 (src_module, dst_module) 形式的有向边"""
        return [(c["src"], c["dst"]) for c in self.connections]

    def get_in_degree(self):
        """计算每个模块（Module对象）的入度"""
        indegree = {m: 0 for m in self.modules}
        for c in self.connections:
            indegree[c["dst"]] += 1
        return indegree

    def compute_processing_time(self, input_module):
        """
        计算总处理时间（最长路径）
        input_module 是 Module 对象
        """
        graph = {m: [] for m in self.modules}
        indegree = {m: 0 for m in self.modules}

        for c in self.connections:
            graph[c["src"]].append(c["dst"])
            indegree[c["dst"]] += 1

        queue = [input_module]
        longest_time = {m: 0 for m in self.modules}

        longest_time[input_module] = input_module.time  

        while queue:
            cur = queue.pop(0)
            for nxt in graph[cur]:
                longest_time[nxt] = max(
                    longest_time[nxt],
                    longest_time[cur] + nxt.time  
                )
                indegree[nxt] -= 1
                if indegree[nxt] == 0:
                    queue.append(nxt)

        return max(longest_time.values()) + self.data_size  # ⭐ 考虑数据量
    
    def expand_task_for_conflict(self):
        """
        智能扩展任务图 (支持同类型模块的端口映射)：
        1. 优先策略：寻找空闲的同类型模块 (Spatial Parallelism)，并自动映射唯一端口
        2. 兜底策略：分时复用 (Temporal Parallelism)
        """
        print("\n=== 开始执行冲突检测与图扩展 (含端口映射) ===")
        
        # --- 步骤 A: 预处理，分析图结构和空闲资源 ---
        
        module_in_conns = {m: {} for m in self.modules}
        active_modules = set()
        
        for conn in self.connections:
            dst = conn['dst']
            dst_port = conn['dst_port']
            
            if dst_port not in module_in_conns[dst]:
                module_in_conns[dst][dst_port] = []
            module_in_conns[dst][dst_port].append(conn)
            
            active_modules.add(conn['src'])
            active_modules.add(conn['dst'])

        # 识别空闲资源池
        spare_pool = {}
        for m in self.modules:
            if m not in active_modules:
                spare_pool.setdefault(m.type, []).append(m)
                
        print(f"空闲资源池: { {k: [m.module_id for m in v] for k,v in spare_pool.items()} }")

        # 收集输出模板
        module_out_templates = {m: [] for m in self.modules}
        for conn in self.connections:
            module_out_templates[conn['src']].append(conn)

        # --- 步骤 B: 解决冲突并重建连接 ---
        
        new_connections = []
        processed_conns = set()
        
        for module, ports in module_in_conns.items():
            for port, conns in ports.items():
                
                # 无冲突
                if len(conns) <= 1:
                    for c in conns:
                        if id(c) not in processed_conns:
                            new_connections.append(c)
                            processed_conns.add(id(c))
                    continue
                
                # === 发现冲突 ===
                print(f"发现冲突: 模块 {module.module_id} 的端口 {port} 有 {len(conns)} 个输入")
                
                # 保留第一个给原模块
                primary_conn = conns[0]
                new_connections.append(primary_conn)
                processed_conns.add(id(primary_conn))
                
                # 处理其余冲突
                for conflict_conn in conns[1:]:
                    if id(conflict_conn) in processed_conns: continue
                    
                    replaced = False
                    # 策略 1: 启用备用模块
                    if module.type in spare_pool and spare_pool[module.type]:
                        spare_module = spare_pool[module.type].pop(0)
                        print(f"  -> 启用备用模块 {spare_module.module_id} (Type: {module.type})")
                        
                        # --- 关键：输入端口映射 (Index Mapping) ---
                        # 1. 找到冲突端口在原模块中的索引
                        try:
                            port_idx = module.input_list.index(port)
                            # 2. 获取备用模块对应索引的端口名
                            spare_in_port = spare_module.input_list[port_idx]
                        except (ValueError, IndexError):
                            print(f"    [警告] 端口映射失败: 模块 {spare_module.module_id} 结构可能与 {module.module_id} 不一致，无法分流。")
                            # 如果找不到对应端口，回退到分批策略，这里直接 continue 跳过 replaced=True
                            continue

                        # 修改入边：指向备用模块的新端口
                        new_conn_in = conflict_conn.copy()
                        new_conn_in['dst'] = spare_module
                        new_conn_in['dst_port'] = spare_in_port # 使用映射后的端口
                        new_connections.append(new_conn_in)
                        
                        # --- 关键：输出端口映射 ---
                        # 复制原模块的后续路径，让备用模块也能把数据传下去
                        for template_out in module_out_templates[module]:
                            # 1. 找到原输出端口的索引
                            src_port_name = template_out['src_port']
                            try:
                                out_port_idx = module.output_list.index(src_port_name)
                                # 2. 获取备用模块对应的输出端口
                                spare_out_port = spare_module.output_list[out_port_idx]
                            except (ValueError, IndexError):
                                # 如果输出端口对不上，说明类型定义有问题，跳过这条输出边
                                continue

                            new_conn_out = template_out.copy()
                            new_conn_out['src'] = spare_module
                            new_conn_out['src_port'] = spare_out_port # 使用映射后的端口
                            new_connections.append(new_conn_out)
                        
                        active_modules.add(spare_module)
                        replaced = True
                    
                    # 策略 2: 分时复用
                    if not replaced:
                        print(f"  -> 无可用资源，采用分时复用")
                        conn_copy = conflict_conn.copy()
                        conn_copy['_virtual_id'] = len(new_connections) 
                        new_connections.append(conn_copy)
                    
                    processed_conns.add(id(conflict_conn))

        print(f"扩展完成: 连接数 {len(self.connections)} -> {len(new_connections)}")
        self.connections = new_connections

    def generate_result(self, chrom):
        """
        根据 chrom 生成 result（含 Buffer 插入）
        """
        # ==========================================
        # 0. 强制压缩/重映射批次号 (新增逻辑)
        # ==========================================
        # 将原始染色体中的 [1, 5, 11, ...] 映射为 [1, 2, 3, ...]
        # 这样能保证输出的可视化结果永远是连续的批次
        unique_batches = sorted(list(set(chrom)))
        batch_mapping = {old: new for new, old in enumerate(unique_batches, start=1)}
        
        # 使用映射后的新批次号
        normalized_chrom = [batch_mapping[b] for b in chrom]
        
        # 后续逻辑使用 normalized_chrom 而不是原始 chrom
        chrom = normalized_chrom

        # ==========================================
        # 1. 初始化结果集
        # ==========================================
        result = {}
        for idx, batch in enumerate(chrom):
            # 防止 chrom 长度与 connections 不一致（防御性编程）
            if idx >= len(self.connections): break
            
            conn = self.connections[idx]
            result.setdefault(batch, []).append({
                "src": conn['src'],
                "src_port": conn['src_port'],
                "dst": conn['dst'],
                "dst_port": conn['dst_port'],
                "original_conn_idx": idx
            })

        buffer_count = 0
        
        # 2. 构建输入/输出事件列表 (FIFO 匹配逻辑)
        module_inputs = {m: [] for m in self.modules}
        module_outputs = {m: [] for m in self.modules}

        sorted_batches = sorted(result.keys())
        for batch in sorted_batches:
            for conn_info in result[batch]:
                if conn_info['dst'] in self.modules:
                    module_inputs[conn_info['dst']].append((batch, conn_info))
                if conn_info['src'] in self.modules:
                    module_outputs[conn_info['src']].append((batch, conn_info))

        # 3. 匹配输入输出并插入 Buffer
        for m in self.modules:
            inputs = module_inputs[m]
            outputs = module_outputs[m]
            
            if not outputs:
                continue

            is_broadcast = (len(inputs) <= 1)
            
            for i, (out_batch, out_conn) in enumerate(outputs):
                in_batch = -1
                
                if m in self.input_modules:
                    in_batch = out_batch 
                elif is_broadcast:
                    if inputs: in_batch = inputs[0][0]
                    else: in_batch = out_batch
                else:
                    if i < len(inputs): in_batch = inputs[i][0]
                    else: in_batch = inputs[-1][0] if inputs else out_batch

                # 判定是否需要 Buffer
                if in_batch < out_batch:
                    buffer_count += 1
                    buf_name = f"buf{buffer_count}"
                    
                    # 查找对应的输出端口名
                    # 注意：如果 out_conn 被修改过（比如已经指向了 spare），这里 src_port 依然是准确的
                    out_port = out_conn['src_port'] 
                    
                    # 1. 在生产批次 (in_batch) 添加: m -> buf
                    result.setdefault(in_batch, []).append({
                        "src": m,
                        "src_port": out_port,
                        "dst": buf_name,
                        "dst_port": "in"
                    })
                    
                    # 2. 修改消费批次 (out_batch) 的连接源头: buf -> dst
                    out_conn['src'] = buf_name
                    out_conn['src_port'] = "out"

        self.result = result

    def analyze_offload_options(self):
        """
        分析任务中的冲突，并为每个连接识别可用的备用资源（同类型模块）。
        返回一个列表 options，长度与 task.connections 一致。
        options[i] = [SpareMod1, SpareMod2, ...] (如果该连接对应的端口有冲突且有备用)
        """
        # 1. 识别所有“同类型”的空闲模块 (Spare Pool)
        active_modules = set()
        for c in self.connections:
            active_modules.add(c['src'])
            active_modules.add(c['dst'])
        
        spare_pool = {} # key: type, value: list of module objects
        for m in self.modules:
            if m not in active_modules:
                spare_pool.setdefault(m.type, []).append(m)

        # 2. 统计端口冲突情况
        # (dst, dst_port) -> list of connection_indices
        port_usage = {}
        for idx, conn in enumerate(self.connections):
            key = (conn['dst'], conn['dst_port'])
            port_usage.setdefault(key, []).append(idx)

        # 3. 为每个连接构建“备用选择列表”
        # offload_options[i] 存储第 i 条连接可以使用的备用模块列表
        offload_options = [[] for _ in self.connections]

        for key, conn_indices in port_usage.items():
            if len(conn_indices) > 1: # 发现冲突
                module = key[0] # 目标模块
                # 如果有同类型的备用模块
                if module.type in spare_pool:
                    spares = spare_pool[module.type]
                    # 为该组冲突中的每一条连接，都提供这些备用选项
                    # GA 稍后会决定哪条连接具体用哪个备用（或者都不用，维持原状）
                    for idx in conn_indices:
                        offload_options[idx] = list(spares) # 浅拷贝列表
        
        return offload_options


    def print_batch_allocation(self):
        """使用 task.result 打印批次分配（包含缓存节点）"""

        if not self.result:
            print("⚠ 尚未生成结果，请先调用 task.generate_result(chrom).")
            return

        print("\n=== 批次调度结果（含缓存） ===")

        for batch in sorted(self.result.keys()):
            print(f"\n批次 {batch}:")
            for conn in self.result[batch]:
                # 处理 src
                if hasattr(conn['src'], "module_id"):  # 真实模块
                    src_id = conn['src'].module_id
                else:  # 是 buffer，直接是字符串
                    src_id = conn['src']

                # 处理 dst
                if hasattr(conn['dst'], "module_id"):
                    dst_id = conn['dst'].module_id
                else:
                    dst_id = conn['dst']

                print(f"  {src_id}[{conn['src_port']}] → {dst_id}[{conn['dst_port']}]")

    