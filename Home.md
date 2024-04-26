```typescript

// 选项
export interface IPublishSubscribeOptions {
  cache: boolean;
}

// 监听类型
export enum PublishSubscribeType {
  ON = 'on',
  ONCE = 'once'
}

// 实例化默认选项
const PublishSubscribeDefaultOptions: IPublishSubscribeOptions = {
  cache: false, // 缓存
};

// 监听默认选项
export interface IPublishSubscribeOnDefaultOptions {
  type: PublishSubscribeType,
  immediate: boolean
}

// 回调
export type PublishSubscribeCallback = (...args: any[]) => any

// 回调队列子项
export interface PublishSubscribeQueuesItem {
  type: PublishSubscribeType,
  callback: PublishSubscribeCallback
}

// 消息MAP子项
export interface IPublishSubscribeMessageItem {
  queues: PublishSubscribeQueuesItem[],
  result?: any
}


// 监听选项
const PublishSubscribeOnDefaultOptions: IPublishSubscribeOnDefaultOptions = {
  type: PublishSubscribeType.ON, // 类型
  immediate: false, // 是否立即执行
};

class PublishSubscribe {
  #messages: Map<string, IPublishSubscribeMessageItem> = new Map();
  #options: Partial<IPublishSubscribeOptions> = {};

  constructor(options?: Partial<IPublishSubscribeOptions>) {
    this.#options = Object.assign({ ...PublishSubscribeDefaultOptions }, options);
  }

  /**
   * 监听事件
   * @param name 事件名称
   * @param callback 事件回调
   * @param options 事件选项
   */
  on(name: string, callback: PublishSubscribeCallback, options?: Partial<IPublishSubscribeOnDefaultOptions>) {
    const {
      type,
      immediate
    } = Object.assign({ ...PublishSubscribeOnDefaultOptions }, options);
    if (!this.#messages.has(name)) {
      this.#messages.set(name, { queues: [] });
    }
    const message = <IPublishSubscribeMessageItem>this.#messages.get(name);

    const { result, queues } = message;

    if (queues.find(item => item.callback === callback)) {
      console.log(`The callback: ${ callback } already exists under name: ${ name }`);
      return;
    }

    queues.push({
      type,
      callback
    });

    if (immediate && Object.hasOwn(message, 'result')) {
      callback(...result);
    }
  }

  /**
   * 解除订阅
   * @param name
   * @param callback
   */
  off(name: string, callback: PublishSubscribeCallback | null) {
    if (!this.#messages.has(name)) {
      return;
    }
    // 释放所有
    if (callback === null) {
      this.#messages.delete(name);
      return;
    }
    const message = <IPublishSubscribeMessageItem>this.#messages.get(name);

    message.result = message.queues.filter(item => item.callback !== callback);
  }

  // 移除所有监听
  offAll () {
    this.#messages.clear();
  }

  /**
   * 监听
   * @param name
   * @param callback
   * @param immediate
   */
  once(name: string, callback:PublishSubscribeCallback, immediate: IPublishSubscribeOnDefaultOptions['immediate'] = false) {
    this.on(name, callback, { type: PublishSubscribeType.ONCE, immediate });
  }

  /**
   * 触发事件
   * @param name
   * @param args
   */
  emit(name: string, ...args: any[]) {

    const message = this.#messages.get(name) ?? { result: null, queues: [] };
    const { queues } = message;
    if (queues.length <= 0) {
      console.warn('No callback for this event `name`:', name);
      return;
    }

    if (this.#options.cache) {
      message.result = args;
    }

    queues.forEach(({ callback }) => callback(...args));
    message.queues = queues.filter(({ type }) => type !== 'once');
    this.#messages.set(name, message);
  }

  trigger = this.emit;

}

export default PublishSubscribe;
```

```javascript
const afterHook = (fn, callback) => {
  return function (...args) {
    const result = fn.apply(this, args)
    return callback(result)
  }
};

const beforeHook = (fn, callback) => {
  return function (...args) {
    const newArgs = callback(...args)
    return fn.apply(this, newArgs)
  }
}
```
```javascript
import { isFunction, isString, normalizeOptions } from 'wenyejie';

/**
 * 监听类型
 * @type {Object}
 * @property {string} ON 监听
 * @property {string} ONCE 监听一次
 */
const PublishSubscribeType = {
  ON: 'on',
  ONCE: 'once'
};

/**
 * 实例化默认选项
 * @type {Object}
 * @property {boolean} cache 是否缓存
 */
const PublishSubscribeDefaultOptions = {
  cache: false, // 缓存
};

/**
 * 选项类型
 * @type {Object}
 * @property {boolean} cache 是否缓存
 */
const PublishSubscribeOptionsType = { 'boolean': 'cache' };

/**
 * 监听选项
 * @type {Object}
 * @property {string} type 监听类型
 * @property {boolean} immediate 是否立即执行
 */
const PublishSubscribeOnDefaultOptions = {
  type: PublishSubscribeType.ON, // 监听类型
  immediate: false, // 是否立即执行
};

/**
 * 监听选项类型
 * @type {Object}
 * @property {string} type 监听类型
 * @property {boolean} immediate 是否立即执行
 */
const PublishSubscribeOnOptionsTypes = { 'string': 'type', 'boolean': 'immediate' };

/**
 * 发布订阅
 */
class PublishSubscribe {
  /**
   * 消息Map
   * @type { Map<string, { queues: { type: string, callback: Function }[], result?: any }> }
   */
  #messages = new Map();
  /**
   * 选项
   * @type {Object}
   * @property {boolean} cache 是否缓存
   */
  #options = {};

  /**
   * 构造方法
   * @param [options = PublishSubscribeDefaultOptions] { Object= } 选项
   */
  constructor(options) {
    this.#options = normalizeOptions(options, PublishSubscribeOptionsType, PublishSubscribeDefaultOptions);
  }

  /**
   * 监听事件
   * @param name { string } 事件名称
   * @param callback { Function } 事件回调
   * @param [options] { Partial<PublishSubscribeOnDefaultOptions> } 事件选项(可选)
   */
  on(name, callback, options) {
    if (!isString(name)) {
      console.warn('The parameter `name` must be a string:', name);
      return;
    }
    if (!isFunction(callback)) {
      console.warn('The parameter `callback` must be a function:', callback);
      return;
    }
    const {
      type,
      immediate
    } = normalizeOptions(options, PublishSubscribeOnOptionsTypes, PublishSubscribeOnDefaultOptions);

    // 初始化消息列表
    if (!this.#messages.has(name)) {
      this.#messages.set(name, { queues: [] });
    }
    const message = this.#messages.get(name);

    const { result, queues } = message;

    if (queues.find(item => item.callback === callback)) {
      console.warn(`The callback: ${callback} already exists under name: ${name}`);
      return;
    }

    queues.push({
      type,
      callback
    });

    if (immediate && result?.length > 0) {
      callback(...result);
    }
  }

  /**
   * 监听
   * @param name { string } 事件名称
   * @param callback { Function } 事件回调
   * @param [immediate] { boolean } 是否立即执行 [默认: false]
   */
  once(name, callback, immediate = false) {
    this.on(name, callback, { type: PublishSubscribeType.ONCE, immediate });
  }

  /**
   * 解除订阅
   * @param name { String | null } 事件名称
   * @param [callback] { Function | null } 事件回调
   */
  off(name, callback) {
    if (name === null) {
      this.#messages.clear();
      return;
    }
    if (!this.#messages.has(name)) {
      console.warn('No callback for this event `name`:', name);
      return;
    }
    // 释放name下的所有回到
    if (callback === null) {
      this.#messages.delete(name);
      return;
    }

    if (!isFunction(callback)) {
      console.warn('The parameter `callback` must be a function:', callback);
      return;
    }
    const message = this.#messages.get(name);

    message.result = message.queues.filter(item => item.callback !== callback);
  }

  /**
   * 触发事件
   * @param name { string } 事件名称
   * @param args { any[] } 事件参数
   */
  emit(name, ...args) {
    if (!isString(name)) {
      console.warn('The parameter `name` must be a string:', name);
      return;
    }
    const message = this.#messages.get(name) ?? { queues: [] };
    const { queues } = message;
    if (queues.length > 0) {
      queues.forEach(({ callback }) => callback(...args));
      message.queues = queues.filter(({ type }) => type !== 'once');
    }
    // 没有监听回调
    else {
      console.warn('No callback for this event `name`:', name);
    }

    if (this.#options.cache) {
      message.result = args;
    }

    this.#messages.set(name, message);
  }

}

export default PublishSubscribe;
```