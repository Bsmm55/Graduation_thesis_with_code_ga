import random
from module import Module

# =====================
# 基础工具函数
# =====================
def compact_rounds(chrom):
    """
    将批次编号规范为 1,2,3,... 连续整数
    """
    unique_batches = sorted(set(chrom))
    mapping = {old: new for new, old in enumerate(unique_batches, start=1)}
    return [mapping[b] for b in chrom]

def penalty_for_empty_rounds(chrom):
    """
    惩罚函数: 批次编号不连续的空洞
    """
    chrom = compact_rounds(chrom)
    rounds = sorted(set(chrom))
    if not rounds:
        return 0
    max_round = rounds[-1]
    empty = max_round - len(rounds)
    return empty * 100

# =====================
# 核心校验逻辑 (适配动态连接)
# =====================

def check_port_conflicts_in_batch(connections, modules):
    """
    检查批次内的输入端口冲突
    connections: 当前批次的连接列表
    modules: 当前批次涉及的模块集合
    """
    for mod in modules:
        port_usage = {}
        for conn in connections:
            if conn["dst"] == mod:
                port = conn.get("dst_port", None)
                if port is None:
                    continue
                    
                if port in port_usage:
                    return True # 发现冲突
                port_usage[port] = conn
    return False

def check_connectivity_in_batch(connections, modules):
    """
    检查批次内的连通性 (BFS)
    """
    if not modules:
        return True
        
    # 构建临时无向图
    graph = {m: [] for m in modules}
    for conn in connections:
        src = conn["src"]
        dst = conn["dst"]
        if src in modules and dst in modules:
            graph[src].append(dst)
            graph[dst].append(src)
    
    # BFS 遍历
    visited = set()
    modules_list = list(modules)
    start_module = modules_list[0]
    queue = [start_module]
    visited.add(start_module)
    
    while queue:
        current = queue.pop(0)
        for neighbor in graph[current]:
            if neighbor not in visited:
                visited.add(neighbor)
                queue.append(neighbor)
    
    # 检查是否所有模块都被访问到
    is_connected = (len(visited) == len(modules))
    return is_connected

def is_batch_validate(chrom, connections):
    """
    校验批次合法性 (连通性 + 端口冲突)
    注意：这里接收的是 virtual_connections (可能包含备用模块)
    """
    chrom = compact_rounds(chrom)
    
    # 1. 按批次分组
    batch_connections = {}
    for idx, batch in enumerate(chrom):
        if batch not in batch_connections:
            batch_connections[batch] = []
        # 注意：使用传入的 connections，而不是 task.connections
        if idx < len(connections):
            batch_connections[batch].append(connections[idx])
    
    # 2. 检查每个批次
    for batch, conns in batch_connections.items():
        # 获取该批次涉及的所有模块
        modules_in_batch = set()
        for conn in conns:
            modules_in_batch.add(conn["src"])
            modules_in_batch.add(conn["dst"])
        
        modules_list = list(modules_in_batch)
        if len(modules_list) <= 1:
            continue
        
        # 检查端口冲突
        if check_port_conflicts_in_batch(conns, modules_list):
            return 1e9 # 巨额惩罚
            
        # 检查连通性
        if not check_connectivity_in_batch(conns, modules_list):
            return 1e9
    
    return 0

def makespan_of_chrom(chrom, task, connections):
    """
    计算 Makespan (总耗时)
    task: 仅用于获取 data_size
    connections: 实际的连接列表 (可能包含备用模块)
    """
    chrom = compact_rounds(chrom)
    
    # 按批次分组
    batch_connections = {}
    for idx, batch in enumerate(chrom):
        if batch not in batch_connections:
            batch_connections[batch] = []
        if idx < len(connections):
            batch_connections[batch].append(connections[idx])
    
    total_time = 0
    
    # 累加每个批次的耗时
    for batch in sorted(batch_connections.keys()):
        conns = batch_connections[batch]
        modules_in_batch = set()
        for conn in conns:
            modules_in_batch.add(conn["src"])
            modules_in_batch.add(conn["dst"])
        
        if not modules_in_batch:
            continue
            
        # 批次时间 = max(该批次内所有模块的处理时间)
        batch_time = max(m.time for m in modules_in_batch)
        exec_time = task.data_size + batch_time
        total_time += exec_time

    return total_time

def validate_io_position(chrom, task, connections):
    """
    检查输入/输出模块的位置约束
    """
    if not chrom: return 1e9
    
    batches = set(chrom)
    min_batch = min(batches)
    max_batch = max(batches)
    
    # 检查输入模块：应该在最早批次有输出
    # 注意：我们检查的是 connections 中的 src 是否属于 task.input_modules
    for input_mod in task.input_modules:
        has_early_output = False
        for idx, conn in enumerate(connections):
            # 即使使用了备用模块，源头通常是不变的，或者我们可以检查虚拟连接的源
            if conn["src"] == input_mod and chrom[idx] == min_batch:
                has_early_output = True
                break
        if not has_early_output:
            return 1e9
            
    # 检查输出模块：应该在最后批次有输入
    for output_mod in task.output_modules:
        has_late_input = False
        for idx, conn in enumerate(connections):
            if conn["dst"] == output_mod and chrom[idx] == max_batch:
                has_late_input = True
                break
        if not has_late_input:
            return 1e9
            
    return 0

def penalty_multi_input_dependency(chrom, task, connections):
    """
    惩罚项：多输入依赖的批次一致性
    """
    chrom = compact_rounds(chrom)
    module_batch_arrivals = {} 

    for idx, batch in enumerate(chrom):
        if idx >= len(connections): break
        conn = connections[idx]
        dst = conn["dst"]
        module_batch_arrivals.setdefault(dst, []).append(batch)

    penalty = 0
    # 遍历 connections 中涉及的所有 dst 模块
    all_dsts = set(c["dst"] for c in connections)
    
    for module in all_dsts:
        # 注意：如果使用了备用模块，module 可能是 spare_module
        required_input_count = len(module.input_list)
        batch_arrivals = module_batch_arrivals.get(module, [])

        if required_input_count > 1:
            if len(set(batch_arrivals)) > 1:
                penalty += 500

    return penalty

# =====================
# 适应度函数 (多目标)
# =====================
def compute_fitness(chrom, task, offload_options=None, weights={'time': 1.0, 'resource': 20.0}):
    """
    计算适应度，支持批次优化和资源选择优化。
    offload_options: 每个连接可选的备用模块列表
    """
    num_conns = len(task.connections)
    
    # 1. 拆分染色体
    # 前 num_conns 位是批次基因，后面是资源基因
    chrom_batch = compact_rounds(chrom[:num_conns])
    
    if len(chrom) > num_conns:
        chrom_res = chrom[num_conns:]
    else:
        # 如果是旧版 GA 调用，没有资源基因，默认为全 0
        chrom_res = [0] * num_conns

    # 2. 构建虚拟连接图 (Virtual Connections)
    virtual_connections = []
    used_spares = set()
    
    for idx, conn in enumerate(task.connections):
        v_conn = conn.copy()
        
        # 处理资源基因
        if offload_options and idx < len(chrom_res):
            choice = chrom_res[idx]
            options = offload_options[idx]
            
            # choice > 0 表示选择了第 (choice-1) 个备用模块
            if choice > 0 and choice <= len(options):
                spare_module = options[choice - 1]
                
                # --- 端口映射逻辑 ---
                try:
                    # 必须保证端口名能对应上
                    orig_dst = conn['dst']
                    port_idx = orig_dst.input_list.index(conn['dst_port'])
                    mapped_port = spare_module.input_list[port_idx]
                    
                    v_conn['dst'] = spare_module
                    v_conn['dst_port'] = mapped_port
                    used_spares.add(spare_module)
                except (ValueError, IndexError):
                    # 映射失败回退到原连接
                    pass
        
        virtual_connections.append(v_conn)

    # 3. 计算各项指标
    penalty_position = validate_io_position(chrom_batch, task, virtual_connections)
    penalty_validate = is_batch_validate(chrom_batch, virtual_connections)
    
    # 核心目标：时间
    time_cost = makespan_of_chrom(chrom_batch, task, virtual_connections)
    
    # 核心目标：资源 (使用备用模块的数量)
    resource_cost = len(used_spares) * 100 
    
    # 其他惩罚
    penalty_empty = penalty_for_empty_rounds(chrom_batch)
    penalty_split = (len(set(chrom_batch)) - 1) * 50
    # penalty_multi = penalty_multi_input_dependency(chrom_batch, task, virtual_connections) # 可选

    # 4. 加权求和
    total_fitness = (
        weights['time'] * time_cost + 
        weights['resource'] * resource_cost + 
        penalty_position + 
        penalty_validate + 
        penalty_empty + 
        penalty_split
    )
    
    return total_fitness

# =====================
# 遗传操作
# =====================
def tournament(population, fitness_list, k=3):
    selected = random.sample(list(zip(population, fitness_list)), k)
    return min(selected, key=lambda x: x[1])[0]

def mutate_mixed(chrom, split_idx, offload_options, max_round):
    """
    混合变异：分别处理批次基因和资源基因
    """
    if random.random() < 0.2: # 变异概率
        idx = random.randint(0, len(chrom) - 1)
        
        if idx < split_idx:
            # 变异批次部分 [1, max_round]
            chrom[idx] = random.randint(1, max_round)
        else:
            # 变异资源部分 [0, len(options)]
            # 需要找到这是第几个连接的资源基因
            res_idx = idx - split_idx
            if offload_options and res_idx < len(offload_options):
                opts_len = len(offload_options[res_idx])
                chrom[idx] = random.randint(0, opts_len)
                
    return chrom

# =====================
# GA 主算法
# =====================
def genetic_algorithm(task, offload_options=None, pop_size=50, generations=1000, 
                      weights={'time': 1.0, 'resource': 20.0}, max_round=10):
    
    num_conns = len(task.connections)
    
    # 如果没传 offload_options，说明是简单模式，补全空列表
    if offload_options is None:
        offload_options = [[] for _ in range(num_conns)]

    # 1. 初始化种群
    population = []
    for _ in range(pop_size):
        # Part A: 批次基因
        chrom_batch = [random.randint(1, max_round) for _ in range(num_conns)]
        
        # Part B: 资源基因
        chrom_res = [random.randint(0, len(opts)) for opts in offload_options]
        
        population.append(chrom_batch + chrom_res)

    best_chrom = None
    best_fitness = float('inf')

    # 2. 进化循环
    for gen in range(generations):
        fitness_list = [compute_fitness(c, task, offload_options, weights) for c in population]

        # 更新最优
        for chrom, fit in zip(population, fitness_list):
            if fit < best_fitness:
                best_fitness = fit
                best_chrom = chrom.copy()
                
                # 打印日志 (仅打印批次部分和非零的资源选择)
                c_batch = compact_rounds(chrom[:num_conns])
                c_res = chrom[num_conns:]
                res_debug = [r for i, r in enumerate(c_res) if r > 0]
                if gen % 10 == 0:
                    print(f"Gen {gen} | Fit={fit:.1f} | Batch:{c_batch} | Spares:{len(res_debug)}")

        # 生成下一代
        new_population = []
        while len(new_population) < pop_size:
            p1 = tournament(population, fitness_list)
            p2 = tournament(population, fitness_list)

            # 交叉
            if random.random() < 0.8:
                point = random.randint(1, len(p1) - 1)
                c1 = p1[:point] + p2[point:]
                c2 = p2[:point] + p1[point:]
            else:
                c1, c2 = p1[:], p2[:]

            # 变异 (传入 split_idx = num_conns)
            c1 = mutate_mixed(c1, num_conns, offload_options, max_round)
            c2 = mutate_mixed(c2, num_conns, offload_options, max_round)

            new_population.extend([c1, c2])

        population = new_population[:pop_size]
    
    return best_chrom, best_fitness